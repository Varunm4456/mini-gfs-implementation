"""
shared/models.py
────────────────
Single source of truth for:
  - System-wide constants
  - All Pydantic request / response models used across Master, ChunkServer, and Client
"""

from pydantic import BaseModel

# ─── Constants ────────────────────────────────────────────────────────────────

CHUNK_SIZE: int = 1 * 1024 * 1024          # 1 MB per chunk
REPLICATION_FACTOR: int = 2                 # each chunk stored on N servers
MASTER_URL: str = "http://localhost:8000"
HEARTBEAT_INTERVAL: int = 5                 # seconds between CS heartbeats


# ─── Master: RegisterChunkServer ──────────────────────────────────────────────

class RegisterRequest(BaseModel):
    address: str        # e.g. "http://localhost:8001"


class RegisterResponse(BaseModel):
    success: bool
    message: str


# ─── Master: Heartbeat ────────────────────────────────────────────────────────

class HeartbeatRequest(BaseModel):
    address: str                    # chunk server's own URL
    chunk_ids: list[str]            # all chunk IDs currently stored


class HeartbeatResponse(BaseModel):
    acknowledged: bool


# ─── Master: AllocateChunks (called by Client before upload) ─────────────────

class AllocateRequest(BaseModel):
    filename: str
    num_chunks: int                 # how many chunks the file was split into


class ChunkAllocation(BaseModel):
    chunk_id: str                   # globally unique, e.g. "abc123_chunk_0"
    primary: str                    # URL of primary chunk server
    replicas: list[str]             # URLs of secondary replicas (excludes primary)


class AllocateResponse(BaseModel):
    filename: str
    allocations: list[ChunkAllocation]


# ─── Master: GetChunkLocations (called by Client before download) ─────────────

class LocateResponse(BaseModel):
    filename: str
    chunks: list[ChunkAllocation]   # ordered list, one entry per chunk


# ─── ChunkServer: WriteChunk (Client → Primary) ───────────────────────────────

class WriteRequest(BaseModel):
    chunk_id: str
    data_b64: str                   # base64-encoded raw bytes
    replicas: list[str]             # secondary URLs; primary fans out to these


class WriteResponse(BaseModel):
    success: bool
    chunk_id: str
    message: str


# ─── ChunkServer: ReplicateChunk (Primary → Secondary) ───────────────────────

class ReplicateRequest(BaseModel):
    chunk_id: str
    data_b64: str                   # same base64-encoded bytes


class ReplicateResponse(BaseModel):
    success: bool
    chunk_id: str


# ─── ChunkServer: ReadChunk (Client → any replica) ───────────────────────────
#
# Request  : GET /read/{chunk_id}   (no body needed)
# Response : raw bytes in HTTP body (application/octet-stream)
#            On error    : JSON {"detail": "..."}


# ─── ChunkServer: ListChunks (debug / heartbeat helper) ──────────────────────

class ChunkListResponse(BaseModel):
    address: str
    chunk_ids: list[str]
