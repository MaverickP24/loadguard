"""
LoadGuard - Entry Point
Run with: python run.py
"""

import sys
import os
import uvicorn

# Ensure all imports resolve
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

if __name__ == "__main__":
    print("""
╔══════════════════════════════════════════════════════════╗
║            LOADGUARD — LOAD SPIKE HANDLER                ║
║                                                          ║
║  Dashboard:    http://localhost:8000                     ║
║  API Docs:     http://localhost:8000/docs                ║
║  Health:       http://localhost:8000/health              ║
║  Stats:        http://localhost:8000/stats               ║
║  Dead Letters: http://localhost:8000/dead-letters        ║
║                                                          ║
║  Load test:    python scripts/load_gen.py                ║
║  Unit tests:   pytest tests/                             ║
╚══════════════════════════════════════════════════════════╝
    """)

    uvicorn.run(
        "api.server:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
        log_level="warning",  # suppress uvicorn noise; app uses its own logger
    )
