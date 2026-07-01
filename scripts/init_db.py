#!/usr/bin/env python3
"""One-shot: initialize (or upgrade) the SQLite schema."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline.db import DB_PATH, init

if __name__ == "__main__":
    init()
    print(f"Initialized {DB_PATH}")
