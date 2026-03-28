"""
master/master.py
────────────────
The Master Server — brain of Mini GFS.

Responsibilities:
  1. Track live chunk servers (register + heartbeat)
  2. Allocate chunk placements when a client uploads a file
  3. Return chunk locations when a client downloads a file

All state is in-memory. A threading.Lock protects every mutation
because FastAPI can serve requests from multiple threads.

No file data ever passes through here — only metadata.
"""

import threading
import time
import uuid
import logging
from collections import defaultdict

from fastapi import FastAPI, HTTPException

# Allow imports from project root when run as `uvicorn master.master:app`
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from shared.models import (
    REPLICATION_FACTOR,
    RegisterRequest, RegisterResponse,
    HeartbeatRequest, HeartbeatResponse,
    AllocateRequest, AllocateResponse, ChunkAllocation,
    LocateResponse,
)

# ─── Logging ──────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="[Master] %(asctime)s  %(levelname)s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("master")

# ─── In-memory state ──────────────────────────────────────────────────────────

# address → {"last_seen": float, "chunks": set[str]}
_servers: dict[str, dict] = {}

# filename → [chunk_id, chunk_id, ...]   (ordered)
_file_table: dict[str, list[str]] = {}

# chunk_id → ChunkAllocation
_chunk_table: dict[str, ChunkAllocation] = {}

# Round-robin index for server selection
_rr_index: int = 0

_lock = threading.Lock()

# ─── Helpers ──────────────────────────────────────────────────────────────────

SERVER_TIMEOUT = 15  # seconds — server considered dead after this


def _live_servers() -> list[str]:
    """Return addresses of servers that sent a heartbeat recently."""
    now = time.time()
    return [
        addr for addr, info in _servers.items()
        if now - info["last_seen"] < SERVER_TIMEOUT
    ]


def _pick_servers(n: int) -> list[str]:
    """
    Pick `n` distinct live servers using round-robin.
    Raises HTTPException if not enough servers are available.
    """
    global _rr_index
    live = _live_servers()
    if len(live) < n:
        raise HTTPException(
            status_code=503,
            detail=f"Need {n} live chunk servers, only {len(live)} available."
        )
    picked = []
    for _ in range(n):
        picked.append(live[_rr_index % len(live)])
        _rr_index += 1
    # Guarantee no duplicates (can happen if len(live) < n before the check above)
    return list(dict.fromkeys(picked))


def _make_chunk_id(filename: str, index: int) -> str:
    """
    Unique chunk ID: short UUID prefix + filename slug + chunk index.
    Example: "a3f2_report_pdf_chunk_0"
    """
    slug = "".join(c if c.isalnum() else "_" for c in filename)[:20]
    prefix = uuid.uuid4().hex[:6]
    return f"{prefix}_{slug}_chunk_{index}"


# ─── FastAPI app ───────────────────────────────────────────────────────────────

app = FastAPI(title="Mini-GFS Master", version="1.0")


# ── 1. RegisterChunkServer ────────────────────────────────────────────────────

@app.post("/register", response_model=RegisterResponse)
def register(req: RegisterRequest):
    """
    Called once by each chunk server on startup.
    Idempotent — re-registering an existing server just resets its timestamp.
    """
    with _lock:
        already_known = req.address in _servers
        _servers[req.address] = {"last_seen": time.time(), "chunks": set()}

    if already_known:
        log.info("Re-registered  %s", req.address)
    else:
        log.info("Registered NEW %s  (total: %d)", req.address, len(_servers))

    return RegisterResponse(success=True, message=f"Registered {req.address}")


# ── 2. Heartbeat ──────────────────────────────────────────────────────────────

@app.post("/heartbeat", response_model=HeartbeatResponse)
def heartbeat(req: HeartbeatRequest):
    """
    Chunk server sends this every HEARTBEAT_INTERVAL seconds.
    Master uses it to:
      - Confirm the server is alive
      - Update the set of chunks it holds (used for consistency checks)
    """
    with _lock:
        if req.address not in _servers:
            # Auto-register servers that missed the explicit /register call
            _servers[req.address] = {"last_seen": time.time(), "chunks": set(req.chunk_ids)}
            log.warning("Auto-registered %s via heartbeat", req.address)
        else:
            _servers[req.address]["last_seen"] = time.time()
            _servers[req.address]["chunks"] = set(req.chunk_ids)

    return HeartbeatResponse(acknowledged=True)


# ── 3. AllocateChunks ─────────────────────────────────────────────────────────

@app.post("/allocate", response_model=AllocateResponse)
def allocate(req: AllocateRequest):
    """
    Client calls this BEFORE uploading a file.

    For each chunk index [0 … num_chunks-1]:
      1. Generate a unique chunk_id
      2. Pick REPLICATION_FACTOR live servers via round-robin
      3. First server = primary, rest = replicas
      4. Record in file_table + chunk_table
      5. Return the full allocation list to the client

    The client then sends each chunk's data directly to its primary,
    which is responsible for replicating to secondaries.
    """
    if req.num_chunks <= 0:
        raise HTTPException(status_code=400, detail="num_chunks must be > 0")

    allocations: list[ChunkAllocation] = []

    with _lock:
        if req.filename in _file_table:
            raise HTTPException(
                status_code=409,
                detail=f"File '{req.filename}' already exists."
            )

        chunk_ids: list[str] = []

        for i in range(req.num_chunks):
            chunk_id = _make_chunk_id(req.filename, i)
            servers = _pick_servers(REPLICATION_FACTOR)   # may raise 503
            primary = servers[0]
            replicas = servers[1:]

            allocation = ChunkAllocation(
                chunk_id=chunk_id,
                primary=primary,
                replicas=replicas,
            )
            _chunk_table[chunk_id] = allocation
            chunk_ids.append(chunk_id)

            allocations.append(allocation)

        _file_table[req.filename] = chunk_ids

    log.info(
        "Allocated %d chunk(s) for '%s': %s",
        req.num_chunks, req.filename,
        [a.chunk_id for a in allocations],
    )
    return AllocateResponse(filename=req.filename, allocations=allocations)


# ── 4. GetChunkLocations ──────────────────────────────────────────────────────

@app.get("/locate/{filename}", response_model=LocateResponse)
def locate(filename: str):
    """
    Client calls this BEFORE downloading a file.

    Returns the ordered list of ChunkAllocations for the file.
    The client fetches each chunk from any server in the list
    (primary first, fall back to replicas on error).
    """
    with _lock:
        if filename not in _file_table:
            raise HTTPException(status_code=404, detail=f"File '{filename}' not found.")

        chunks = [_chunk_table[cid] for cid in _file_table[filename]]

    log.info("Located %d chunk(s) for '%s'", len(chunks), filename)
    return LocateResponse(filename=filename, chunks=chunks)


# ── 5. Status (debug) ─────────────────────────────────────────────────────────

@app.get("/status")
def status():
    """Human-readable snapshot of master state. Useful for debugging."""
    with _lock:
        live = _live_servers()
        return {
            "live_servers": live,
            "all_servers": list(_servers.keys()),
            "files": {
                fname: chunks
                for fname, chunks in _file_table.items()
            },
            "chunk_count": len(_chunk_table),
        }
