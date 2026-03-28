"""
master/run.py
─────────────
Entry point for the Master Server.
Run with:  python master/run.py
"""

import uvicorn

if __name__ == "__main__":
    uvicorn.run(
        "master.master:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
        log_level="info",
    )
