"""
client/main.py
──────────────
CLI entry point for the Mini-GFS client.

Usage:
    # Upload a file
    python client/main.py upload <local_path> <gfs_filename>

    # Download a file
    python client/main.py download <gfs_filename> <local_path>

    # Check master status
    python client/main.py status
"""

import sys
import os
import requests

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from shared.models import MASTER_URL
from client.client import upload, download


def cmd_upload(args: list[str]) -> None:
    if len(args) != 2:
        print("Usage: python client/main.py upload <local_path> <gfs_filename>")
        sys.exit(1)
    local_path, gfs_filename = args
    upload(local_path, gfs_filename)


def cmd_download(args: list[str]) -> None:
    if len(args) != 2:
        print("Usage: python client/main.py download <gfs_filename> <local_path>")
        sys.exit(1)
    gfs_filename, local_path = args
    download(gfs_filename, local_path)


def cmd_status(_args: list[str]) -> None:
    try:
        resp = requests.get(f"{MASTER_URL}/status", timeout=5)
        resp.raise_for_status()
        data = resp.json()
        print("\n== Master Status ==========================")
        print(f"  Live servers : {data['live_servers']}")
        print(f"  All servers  : {data['all_servers']}")
        print(f"  Total chunks : {data['chunk_count']}")
        print(f"  Files stored :")
        for fname, chunks in data["files"].items():
            print(f"    {fname}  ->  {len(chunks)} chunk(s): {chunks}")
        print("===========================================\n")
    except Exception as e:
        print(f"Could not reach master: {e}")
        sys.exit(1)


COMMANDS = {
    "upload":   cmd_upload,
    "download": cmd_download,
    "status":   cmd_status,
}

if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in COMMANDS:
        print("Mini-GFS Client")
        print("Commands: upload | download | status")
        print()
        print("  python client/main.py upload   <local_path> <gfs_filename>")
        print("  python client/main.py download <gfs_filename> <local_path>")
        print("  python client/main.py status")
        sys.exit(1)

    command = sys.argv[1]
    rest    = sys.argv[2:]
    COMMANDS[command](rest)
