"""
client/client.py
────────────────
Mini-GFS Client — upload and download files through the distributed system.

Upload flow:
  1. Split local file into CHUNK_SIZE chunks
  2. POST /allocate  → Master assigns (chunk_id, primary, replicas) per chunk
  3. POST /write     → Send each chunk to its primary (parallel)
     Primary handles replication to secondaries automatically

Download flow:
  1. GET /locate/{filename} → Master returns ordered chunk list
  2. GET /read/{chunk_id}   → Fetch each chunk (try primary, fall back to replicas)
  3. Reassemble chunks in order → write to local file
"""

import base64
import logging
import math
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from shared.models import (
    CHUNK_SIZE, MASTER_URL,
    AllocateRequest, AllocateResponse,
    LocateResponse,
    ChunkAllocation,
    WriteRequest, WriteResponse,
)

# ─── Logging ──────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="[Client] %(asctime)s  %(levelname)s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("client")


# ─── Upload ───────────────────────────────────────────────────────────────────

def upload(local_path: str, gfs_filename: str) -> None:
    """
    Upload a local file to Mini-GFS.

    Args:
        local_path   : path to the file on local disk
        gfs_filename : name the file will be stored under in GFS
    """
    if not os.path.exists(local_path):
        raise FileNotFoundError(f"Local file not found: {local_path}")

    file_size = os.path.getsize(local_path)
    num_chunks = max(1, math.ceil(file_size / CHUNK_SIZE))

    log.info(
        "Uploading '%s' → GFS:'%s'  (%.2f KB, %d chunk(s))",
        local_path, gfs_filename, file_size / 1024, num_chunks,
    )

    # ── Step 1: Ask master for chunk placements ──
    allocations = _allocate(gfs_filename, num_chunks)

    # ── Step 2: Split file and send each chunk to its primary ──
    with open(local_path, "rb") as f:
        chunks_data = []
        for _ in range(num_chunks):
            chunk_bytes = f.read(CHUNK_SIZE)
            if chunk_bytes:
                chunks_data.append(chunk_bytes)

    if len(chunks_data) != len(allocations):
        raise RuntimeError(
            f"Chunk count mismatch: read {len(chunks_data)}, allocated {len(allocations)}"
        )

    # Upload all chunks in parallel
    errors: list[str] = []
    with ThreadPoolExecutor(max_workers=min(num_chunks, 8)) as pool:
        futures = {
            pool.submit(_write_chunk, alloc, data): alloc.chunk_id
            for alloc, data in zip(allocations, chunks_data)
        }
        for future in as_completed(futures):
            chunk_id = futures[future]
            err = future.result()
            if err:
                errors.append(err)
            else:
                log.info("  ✓ chunk %s uploaded", chunk_id)

    if errors:
        raise RuntimeError(f"Upload failed:\n" + "\n".join(errors))

    log.info("Upload complete: '%s' (%d chunk(s))", gfs_filename, num_chunks)


def _allocate(gfs_filename: str, num_chunks: int) -> list[ChunkAllocation]:
    """POST /allocate to master. Returns list of ChunkAllocation."""
    payload = AllocateRequest(filename=gfs_filename, num_chunks=num_chunks).model_dump()
    try:
        resp = requests.post(f"{MASTER_URL}/allocate", json=payload, timeout=10)
        resp.raise_for_status()
    except requests.HTTPError as e:
        raise RuntimeError(f"Master allocation failed: {resp.status_code} {resp.text}") from e
    except requests.RequestException as e:
        raise RuntimeError(f"Cannot reach Master at {MASTER_URL}: {e}") from e

    data = AllocateResponse.model_validate(resp.json())
    return data.allocations


def _write_chunk(alloc: ChunkAllocation, data: bytes) -> str | None:
    """
    Send one chunk to its primary chunk server.
    Primary will replicate to secondaries.
    Returns None on success, error string on failure.
    """
    encoded = base64.b64encode(data).decode("utf-8")
    payload = WriteRequest(
        chunk_id=alloc.chunk_id,
        data_b64=encoded,
        replicas=alloc.replicas,
    ).model_dump()

    try:
        resp = requests.post(f"{alloc.primary}/write", json=payload, timeout=30)
        resp.raise_for_status()
        return None
    except requests.HTTPError:
        return f"Write failed for chunk {alloc.chunk_id} on {alloc.primary}: {resp.status_code} {resp.text}"
    except requests.RequestException as e:
        return f"Write failed for chunk {alloc.chunk_id} on {alloc.primary}: {e}"


# ─── Download ─────────────────────────────────────────────────────────────────

def download(gfs_filename: str, local_path: str) -> None:
    """
    Download a file from Mini-GFS and write it to local disk.

    Args:
        gfs_filename : name of the file in GFS
        local_path   : where to write the reconstructed file
    """
    log.info("Downloading GFS:'%s' → '%s'", gfs_filename, local_path)

    # ── Step 1: Ask master for chunk locations ──
    chunks = _locate(gfs_filename)
    log.info("Found %d chunk(s) for '%s'", len(chunks), gfs_filename)

    # ── Step 2: Fetch chunks (in ORDER — can't parallelise reassembly) ──
    # We fetch in parallel but sort results by index before writing.
    fetched: dict[int, bytes] = {}
    errors: list[str] = []

    with ThreadPoolExecutor(max_workers=min(len(chunks), 8)) as pool:
        futures = {
            pool.submit(_read_chunk, alloc): idx
            for idx, alloc in enumerate(chunks)
        }
        for future in as_completed(futures):
            idx = futures[future]
            result = future.result()
            if isinstance(result, bytes):
                fetched[idx] = result
                log.info("  ✓ chunk[%d] %s fetched (%d bytes)", idx, chunks[idx].chunk_id, len(result))
            else:
                errors.append(result)

    if errors:
        raise RuntimeError(f"Download failed:\n" + "\n".join(errors))

    # ── Step 3: Reassemble in order ──
    os.makedirs(os.path.dirname(os.path.abspath(local_path)), exist_ok=True)
    with open(local_path, "wb") as f:
        for idx in sorted(fetched.keys()):
            f.write(fetched[idx])

    total_bytes = sum(len(v) for v in fetched.values())
    log.info("Download complete: '%s' → '%s' (%.2f KB)", gfs_filename, local_path, total_bytes / 1024)


def _locate(gfs_filename: str) -> list[ChunkAllocation]:
    """GET /locate/{filename} from master. Returns ordered chunk list."""
    try:
        resp = requests.get(f"{MASTER_URL}/locate/{gfs_filename}", timeout=10)
        resp.raise_for_status()
    except requests.HTTPError:
        raise RuntimeError(f"Master locate failed: {resp.status_code} {resp.text}")
    except requests.RequestException as e:
        raise RuntimeError(f"Cannot reach Master at {MASTER_URL}: {e}")

    data = LocateResponse.model_validate(resp.json())
    return data.chunks


def _read_chunk(alloc: ChunkAllocation) -> bytes | str:
    """
    Fetch raw bytes for one chunk.

    Tries the primary first, then each replica in order.
    Returns bytes on success, error string if ALL servers fail.

    This is the core of fault tolerance on reads:
    even if the primary is down, we still serve the file.
    """
    servers = [alloc.primary] + alloc.replicas
    last_error = ""

    for server in servers:
        try:
            resp = requests.get(f"{server}/read/{alloc.chunk_id}", timeout=15)
            if resp.status_code == 200:
                return resp.content          # raw bytes, not JSON
            last_error = f"{server}: HTTP {resp.status_code}"
        except requests.RequestException as e:
            last_error = f"{server}: {e}"
            log.warning("  Failed to read chunk %s from %s — trying next replica", alloc.chunk_id, server)

    return f"All replicas failed for chunk {alloc.chunk_id}. Last error: {last_error}"
