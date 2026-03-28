"""
chunkserver/chunkserver.py
──────────────────────────
Chunk Server — stores and serves raw chunk data.

One instance = one process = one storage directory.
Multiple instances run on different ports to simulate distributed nodes.

Responsibilities:
  1. Register with Master on startup
  2. Send heartbeats to Master every HEARTBEAT_INTERVAL seconds
  3. Accept chunk writes from the client (primary role)
  4. Fan-out replication to secondary servers (primary role)
  5. Accept replicated chunks from the primary (secondary role)
  6. Serve chunk reads to the client (any replica)

Storage layout:
  {storage_dir}/
    {chunk_id}.bin    ← raw binary chunk file
"""

import base64
import logging
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import asynccontextmanager

import requests
from fastapi import FastAPI, HTTPException
from fastapi.responses import Response

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from shared.models import (
    HEARTBEAT_INTERVAL, MASTER_URL,
    RegisterRequest,
    HeartbeatRequest,
    WriteRequest, WriteResponse,
    ReplicateRequest, ReplicateResponse,
    ChunkListResponse,
)

# ─── Logging ──────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="[ChunkServer:%(port)s] %(asctime)s  %(levelname)s  %(message)s",
    datefmt="%H:%M:%S",
)

# Port and storage dir are injected at startup via env vars (set by run.py)
PORT: int = int(os.environ.get("CS_PORT", 8001))
STORAGE_DIR: str = os.environ.get("CS_STORAGE_DIR", f"storage/cs_{PORT}")
MY_ADDRESS: str = f"http://localhost:{PORT}"

log = logging.LoggerAdapter(
    logging.getLogger("chunkserver"),
    {"port": PORT},
)

# ─── Helpers ──────────────────────────────────────────────────────────────────

def _chunk_path(chunk_id: str) -> str:
    return os.path.join(STORAGE_DIR, f"{chunk_id}.bin")


def _list_chunk_ids() -> list[str]:
    """All chunk IDs currently on disk (strip .bin extension)."""
    try:
        return [f[:-4] for f in os.listdir(STORAGE_DIR) if f.endswith(".bin")]
    except FileNotFoundError:
        return []


def _write_to_disk(chunk_id: str, data: bytes) -> None:
    os.makedirs(STORAGE_DIR, exist_ok=True)
    with open(_chunk_path(chunk_id), "wb") as f:
        f.write(data)


def _read_from_disk(chunk_id: str) -> bytes:
    path = _chunk_path(chunk_id)
    if not os.path.exists(path):
        raise FileNotFoundError(chunk_id)
    with open(path, "rb") as f:
        return f.read()


# ─── Master registration + heartbeat ──────────────────────────────────────────

def _register_with_master() -> None:
    """
    Called once at startup. Retries until Master is reachable.
    This lets you start chunk servers before the master is fully up.
    """
    payload = RegisterRequest(address=MY_ADDRESS).model_dump()
    for attempt in range(1, 11):
        try:
            resp = requests.post(f"{MASTER_URL}/register", json=payload, timeout=3)
            resp.raise_for_status()
            log.info("Registered with Master at %s", MASTER_URL)
            return
        except Exception as exc:
            log.warning("Register attempt %d failed: %s — retrying in 2s", attempt, exc)
            time.sleep(2)
    log.error("Could not register with Master after 10 attempts. Continuing anyway.")


def _heartbeat_loop() -> None:
    """
    Background thread: sends heartbeat to Master every HEARTBEAT_INTERVAL seconds.
    Includes the list of chunk IDs currently on disk so Master can reconcile state.
    """
    while True:
        time.sleep(HEARTBEAT_INTERVAL)
        try:
            payload = HeartbeatRequest(
                address=MY_ADDRESS,
                chunk_ids=_list_chunk_ids(),
            ).model_dump()
            requests.post(f"{MASTER_URL}/heartbeat", json=payload, timeout=3)
        except Exception as exc:
            log.warning("Heartbeat failed: %s", exc)


# ─── Lifespan: startup / shutdown ─────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    # ── Startup ──
    os.makedirs(STORAGE_DIR, exist_ok=True)
    log.info("Storage directory: %s", os.path.abspath(STORAGE_DIR))

    _register_with_master()

    hb_thread = threading.Thread(target=_heartbeat_loop, daemon=True)
    hb_thread.start()
    log.info("Heartbeat thread started (interval: %ds)", HEARTBEAT_INTERVAL)

    yield  # server runs here

    # ── Shutdown (nothing to clean up for now) ──
    log.info("Shutting down.")


# ─── FastAPI app ───────────────────────────────────────────────────────────────

app = FastAPI(title=f"Mini-GFS ChunkServer :{PORT}", version="1.0", lifespan=lifespan)


# ── 1. WriteChunk  (Client → Primary) ────────────────────────────────────────

@app.post("/write", response_model=WriteResponse)
def write_chunk(req: WriteRequest):
    """
    Receives a chunk from the client (primary role).

    Steps:
      1. Decode base64 → raw bytes
      2. Write to local disk
      3. Fan-out ReplicateChunk to all secondaries IN PARALLEL
      4. Return success only after ALL replicas ACK

    Failing even one replica returns 500 so the client knows the
    replication target was not fully met.
    """
    # 1. Decode
    try:
        data = base64.b64decode(req.data_b64)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid base64 data.")

    # 2. Write locally
    _write_to_disk(req.chunk_id, data)
    log.info("Wrote chunk %s  (%d bytes)", req.chunk_id, len(data))

    # 3. Replicate to secondaries in parallel
    if req.replicas:
        _replicate_parallel(req.chunk_id, req.data_b64, req.replicas)

    return WriteResponse(
        success=True,
        chunk_id=req.chunk_id,
        message=f"Stored on primary + {len(req.replicas)} replica(s).",
    )


def _replicate_parallel(chunk_id: str, data_b64: str, replicas: list[str]) -> None:
    """
    Send ReplicateChunk to each secondary concurrently.
    Raises HTTPException if any replica fails — the write is then considered failed.
    """
    payload = ReplicateRequest(chunk_id=chunk_id, data_b64=data_b64).model_dump()
    errors: list[str] = []

    with ThreadPoolExecutor(max_workers=len(replicas)) as pool:
        futures = {
            pool.submit(_send_replicate, replica_url, payload): replica_url
            for replica_url in replicas
        }
        for future in as_completed(futures):
            replica_url = futures[future]
            err = future.result()          # returns None on success, str on error
            if err:
                errors.append(err)

    if errors:
        raise HTTPException(
            status_code=500,
            detail=f"Replication failed for chunk {chunk_id}: {'; '.join(errors)}",
        )
    log.info("Replicated chunk %s to %d server(s)", chunk_id, len(replicas))


def _send_replicate(replica_url: str, payload: dict) -> str | None:
    """Worker: POST /replicate to one secondary. Returns error string or None."""
    try:
        resp = requests.post(f"{replica_url}/replicate", json=payload, timeout=10)
        resp.raise_for_status()
        return None
    except Exception as exc:
        log.error("Replication to %s failed: %s", replica_url, exc)
        return f"{replica_url}: {exc}"


# ── 2. ReplicateChunk  (Primary → Secondary) ─────────────────────────────────

@app.post("/replicate", response_model=ReplicateResponse)
def replicate_chunk(req: ReplicateRequest):
    """
    Receives a replicated chunk from the primary.
    Decode and write to disk — no further fan-out (secondaries don't re-replicate).
    """
    try:
        data = base64.b64decode(req.data_b64)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid base64 data.")

    _write_to_disk(req.chunk_id, data)
    log.info("Replicated chunk %s  (%d bytes)", req.chunk_id, len(data))

    return ReplicateResponse(success=True, chunk_id=req.chunk_id)


# ── 3. ReadChunk  (Client → any replica) ─────────────────────────────────────

@app.get("/read/{chunk_id}")
def read_chunk(chunk_id: str):
    """
    Serve raw chunk bytes to the client.
    Returns application/octet-stream so the client can stream directly to disk.
    """
    try:
        data = _read_from_disk(chunk_id)
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail=f"Chunk '{chunk_id}' not found.")

    log.info("Served chunk %s  (%d bytes)", chunk_id, len(data))
    return Response(content=data, media_type="application/octet-stream")


# ── 4. ListChunks  (debug / heartbeat helper) ─────────────────────────────────

@app.get("/chunks", response_model=ChunkListResponse)
def list_chunks():
    """List all chunk IDs stored on this server. Useful for debugging."""
    return ChunkListResponse(address=MY_ADDRESS, chunk_ids=_list_chunk_ids())
