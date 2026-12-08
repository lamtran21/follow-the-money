"""MongoDB connection helper for the serve layer.

Reads MONGODB_URI_WRITER / MONGODB_URI_READER from the environment or the project `.env`.
Empty values fall back to the local `ftm-atlas` container (mongodb/mongodb-atlas-local).
The same code runs on Atlas M0 once the two URIs point there.
"""
from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LOCAL_URI = "mongodb://localhost:27017/?directConnection=true"
DB_NAME = "aml"


def load_env(path: Path = ROOT / ".env") -> None:
    """Load KEY=VALUE lines from .env into os.environ (existing env vars win). Values are never printed."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip().strip('"').strip("'")
        if v and not os.environ.get(k):
            os.environ[k] = v


def mongo_uri(role: str = "writer") -> str:
    load_env()
    key = "MONGODB_URI_WRITER" if role == "writer" else "MONGODB_URI_READER"
    return os.environ.get(key) or os.environ.get("MONGODB_URI") or LOCAL_URI


def get_db(role: str = "writer", timeout_ms: int = 10_000):
    from pymongo import MongoClient

    client = MongoClient(mongo_uri(role), serverSelectionTimeoutMS=timeout_ms, tz_aware=True)
    return client[DB_NAME]
