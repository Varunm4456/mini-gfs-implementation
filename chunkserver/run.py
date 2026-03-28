"""
chunkserver/run.py
──────────────────
Entry point for a Chunk Server instance.

Usage:
    python chunkserver/run.py --port 8001 --storage storage/cs1
    python chunkserver/run.py --port 8002 --storage storage/cs2
    python chunkserver/run.py --port 8003 --storage storage/cs3

Each instance is a fully independent server on its own port.
Port and storage dir are passed via CLI args and forwarded as
environment variables so chunkserver.py can read them at import time.
"""

import argparse
import os
import uvicorn


def parse_args():
    parser = argparse.ArgumentParser(description="Mini-GFS Chunk Server")
    parser.add_argument("--port",    type=int, default=8001,           help="Port to listen on")
    parser.add_argument("--storage", type=str, default=None,           help="Directory to store chunks")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    storage = args.storage or f"storage/cs_{args.port}"

    # Inject config as env vars — chunkserver.py reads these at module load time
    os.environ["CS_PORT"]        = str(args.port)
    os.environ["CS_STORAGE_DIR"] = storage

    print(f"[ChunkServer] Starting on port {args.port}, storage: {storage}")

    uvicorn.run(
        "chunkserver.chunkserver:app",
        host="0.0.0.0",
        port=args.port,
        reload=False,
        log_level="warning",   # suppress uvicorn noise; our logger handles info
    )
