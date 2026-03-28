# Mini GFS — Simplified Google File System

A distributed file system prototype inspired by the [Google File System (2003)](https://static.googleusercontent.com/media/research.google.com/en//archive/gfs-sosp2003.pdf), built with Python and REST APIs.

Demonstrates real distributed systems concepts: **chunking**, **replication**, **primary-secondary writes**, and **fault-tolerant reads** — all running as independent local processes.

---

## Architecture

```
                        ┌─────────────────┐
                        │  MASTER SERVER  │
                        │   :8000         │
                        │                 │
                        │ - file→chunks   │
                        │ - chunk→servers │
                        │ - CS heartbeats │
                        └────────┬────────┘
                                 │  Control plane (metadata only)
              ┌──────────────────┼──────────────────┐
              │                  │                  │
   ┌──────────▼──────┐  ┌────────▼────────┐  ┌─────▼───────────┐
   │  CHUNK SERVER 1 │  │  CHUNK SERVER 2 │  │  CHUNK SERVER 3 │
   │     :8001       │  │     :8002       │  │     :8003       │
   │  storage/cs1/   │  │  storage/cs2/   │  │  storage/cs3/   │
   └─────────────────┘  └─────────────────┘  └─────────────────┘
              ▲                  ▲                  ▲
              └──────────────────┴──────────────────┘
                        Data plane (chunk bytes)
                                 ▲
                        ┌────────┴────────┐
                        │     CLIENT      │
                        │  upload/download│
                        └─────────────────┘
```

**Key insight from the original GFS paper:** the Master handles only metadata — it never touches file data. The Client talks to the Master once to get chunk locations, then communicates directly with Chunk Servers for all data transfers. The Master is never a data bottleneck.

---

## How It Works

### Upload Flow

```
Client
  |-- POST /allocate ----------------------> Master
  |<-- [{chunk_id, primary, replicas}, ...]
  |
  |-- POST /write {chunk_id, data} -------> ChunkServer (primary)
                                                |-- POST /replicate --> CS replica 1
                                                |-- POST /replicate --> CS replica 2
                                                |<-- all ACK'd
  |<-- success
```

1. Client splits the file into 1 MB chunks
2. Client asks Master to allocate placements — Master picks servers via round-robin and returns `(chunk_id, primary, replicas)` for each chunk
3. Client sends each chunk directly to its **primary** chunk server
4. Primary writes the chunk locally, then fans out replication to all secondaries **in parallel**
5. Success is returned only after every replica has acknowledged

### Download Flow

```
Client
  |-- GET /locate/{filename} -------------> Master
  |<-- [{chunk_id, primary, replicas}, ...]
  |
  |-- GET /read/{chunk_id} --------------> ChunkServer (primary or any replica)
  |<-- raw bytes
  |
  Reassemble chunks in order -> write to local file
```

1. Client asks Master for the ordered list of chunk locations
2. Client fetches each chunk from any available server (primary first, falls back to replicas)
3. Chunks are reassembled in the correct order into the output file

### Replication & Fault Tolerance

- Every chunk is stored on **2 servers** (`REPLICATION_FACTOR = 2`)
- Master selects placement — client and chunk servers never decide where data lives
- On reads: if a server is unreachable, the client silently tries the next replica
- Chunk servers send **heartbeats** to the Master every 5 seconds including their current chunk inventory
- Master marks a server dead if no heartbeat is received for 15 seconds

---

## Project Structure

```
mini-gfs/
├── requirements.txt
├── shared/
│   └── models.py          # Pydantic models + constants shared across all components
├── master/
│   ├── master.py          # FastAPI app — metadata store + allocation logic
│   └── run.py             # Entry point
├── chunkserver/
│   ├── chunkserver.py     # FastAPI app — chunk read / write / replicate
│   └── run.py             # Entry point (accepts --port and --storage args)
├── client/
│   ├── client.py          # Upload / download logic
│   └── main.py            # CLI entry point
└── storage/               # Created at runtime — one subdirectory per chunk server
    ├── cs1/               # chunk files: {chunk_id}.bin
    ├── cs2/
    └── cs3/
```

---

## REST API Reference

### Master — `http://localhost:8000`

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/register` | Chunk server registers itself on startup |
| `POST` | `/heartbeat` | Chunk server sends periodic liveness ping + chunk inventory |
| `POST` | `/allocate` | Client requests chunk placements before uploading a file |
| `GET` | `/locate/{filename}` | Client requests chunk locations before downloading a file |
| `GET` | `/status` | Debug view of full master state |

### Chunk Server — `http://localhost:800{1,2,3}`

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/write` | Receive chunk from client (primary role); fan-out to replicas |
| `POST` | `/replicate` | Receive replicated chunk from primary (secondary role) |
| `GET` | `/read/{chunk_id}` | Serve raw chunk bytes to client |
| `GET` | `/chunks` | List all chunk IDs stored on this server |

---

## Setup

**Requirements:** Python 3.10+

```bash
# Clone / navigate to the project
cd mini-gfs

# Install dependencies
pip install -r requirements.txt
```

---

## Running the System

Open **4 separate terminals**, all from the `mini-gfs/` directory.

```bash
# Terminal 1 — Master Server
python master/run.py

# Terminal 2 — Chunk Server 1
python chunkserver/run.py --port 8001 --storage storage/cs1

# Terminal 3 — Chunk Server 2
python chunkserver/run.py --port 8002 --storage storage/cs2

# Terminal 4 — Chunk Server 3
python chunkserver/run.py --port 8003 --storage storage/cs3
```

Wait a few seconds for all chunk servers to register with the Master, then use the client:

```bash
# Upload a file
python client/main.py upload path/to/local/file.txt myfile.txt

# Download a file
python client/main.py download myfile.txt path/to/output.txt

# Check system status
python client/main.py status
```

---

## Example Session

```
$ python client/main.py upload storage/test_input.bin myfile.bin
[Client] Uploading 'storage/test_input.bin' -> GFS:'myfile.bin'  (2176.00 KB, 3 chunk(s))
[Client]   ✓ chunk 42d8bc_myfile_bin_chunk_0 uploaded
[Client]   ✓ chunk 6864e3_myfile_bin_chunk_1 uploaded
[Client]   ✓ chunk c85d12_myfile_bin_chunk_2 uploaded
[Client] Upload complete: 'myfile.bin' (3 chunk(s))

$ python client/main.py download myfile.bin storage/output.bin
[Client] Downloading GFS:'myfile.bin' -> 'storage/output.bin'
[Client] Found 3 chunk(s) for 'myfile.bin'
[Client]   ✓ chunk[0] 42d8bc_myfile_bin_chunk_0 fetched (1048576 bytes)
[Client]   ✓ chunk[1] 6864e3_myfile_bin_chunk_1 fetched (1048576 bytes)
[Client]   ✓ chunk[2] c85d12_myfile_bin_chunk_2 fetched (131072 bytes)
[Client] Download complete: 'myfile.bin' -> 'storage/output.bin' (2176.00 KB)

$ python client/main.py status
== Master Status ==========================
  Live servers : ['http://localhost:8001', 'http://localhost:8002', 'http://localhost:8003']
  Total chunks : 3
  Files stored :
    myfile.bin  ->  3 chunk(s): ['42d8bc_myfile_bin_chunk_0', ...]
===========================================
```

---

## Configuration

All constants are in `shared/models.py`:

| Constant | Default | Description |
|----------|---------|-------------|
| `CHUNK_SIZE` | `1 MB` | Size of each chunk (real GFS uses 64 MB) |
| `REPLICATION_FACTOR` | `2` | Number of servers each chunk is stored on |
| `MASTER_URL` | `http://localhost:8000` | Master server address |
| `HEARTBEAT_INTERVAL` | `5` seconds | How often chunk servers ping the master |

---

## Concepts Demonstrated

| Concept | Where |
|---------|-------|
| **File chunking** | `client.py` — `math.ceil(size / CHUNK_SIZE)` |
| **Metadata separation** | Master stores only names/locations, never data |
| **Primary-secondary replication** | `chunkserver.py` — `_replicate_parallel()` |
| **Parallel replication fan-out** | `ThreadPoolExecutor` in `_replicate_parallel` |
| **Replica fallback on reads** | `client.py` — `_read_chunk()` tries primary then replicas |
| **Heartbeat-based liveness** | `chunkserver.py` — background `_heartbeat_loop()` thread |
| **Round-robin placement** | `master.py` — `_pick_servers()` |
| **Concurrent request handling** | FastAPI + uvicorn handle all concurrency |

---

## Limitations vs Real GFS

This is a learning prototype. Real GFS additionally handles:

- **Lease-based mutations** — primary holds a timed lease; prevents split-brain on writes
- **Operation log + checkpoints** — Master state survives restarts
- **Chunk version numbers** — detect stale replicas after failure + recovery
- **Re-replication** — Master notices under-replicated chunks and fixes them
- **Directory namespace** — hierarchical paths, not flat filenames
- **Append semantics** — atomic record append used by MapReduce pipelines
- **Shadow masters** — read-only replicas of Master for availability
