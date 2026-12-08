"""Create the Atlas Search indexes (local ftm-atlas or Atlas M0; same API: createSearchIndexes).

  explanations.explanations_search   narrative (lucene.english full text) plus alert / wallet text fields
                                     (address, alert_type, destinations), facets on category, behaviour, hop
  wallet_profiles.profiles_search    profile_text full text, facets on behaviour, features.seed_category,
                                     features.hop

Idempotent: an existing index with the same name gets its definition updated.
Waits until each index is queryable (prints status). Run after load_mongo.py:
    python src/serve/atlas_indexes.py
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

from pymongo.operations import SearchIndexModel

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.serve.mongo_conn import get_db  # noqa: E402

EXPLANATIONS_DEF = {
    "mappings": {
        "dynamic": False,
        "fields": {
            "narrative": {"type": "string", "analyzer": "lucene.english"},
            "address": [{"type": "string", "analyzer": "lucene.keyword"}, {"type": "token"}],
            "alert_type": [{"type": "string"}, {"type": "token"}],
            "category": [{"type": "string"}, {"type": "token"}],
            "behaviour": [{"type": "string"}, {"type": "token"}],
            "hop": {"type": "number"},
            "incident_id": {"type": "token"},
            "placeholder": {"type": "boolean"},
            "model": {"type": "token"},
            "alert": {"type": "document", "dynamic": False, "fields": {
                "tx_hash": {"type": "token"}, "source": {"type": "token"}, "event_time": {"type": "date"}}},
            "destinations": {"type": "string"},
        },
    }
}
PROFILES_DEF = {
    "mappings": {
        "dynamic": False,
        "fields": {
            "profile_text": {"type": "string", "analyzer": "lucene.english"},
            "behaviour": [{"type": "string"}, {"type": "token"}],
            "features": {"type": "document", "dynamic": False, "fields": {
                "seed_category": [{"type": "string"}, {"type": "token"}],
                "hop": {"type": "number"},
                "risk_score": {"type": "number"}}},
            "top_destinations": {"type": "document", "dynamic": False, "fields": {
                "label": {"type": "string", "analyzer": "lucene.english"}}},
        },
    }
}
INDEXES = [("explanations", "explanations_search", EXPLANATIONS_DEF),
           ("wallet_profiles", "profiles_search", PROFILES_DEF)]


def ensure(coll, name: str, definition: dict) -> None:
    existing = {i["name"]: i for i in coll.list_search_indexes()}
    if name in existing:
        coll.update_search_index(name, definition)
        print(f"{coll.name}.{name}: updated")
    else:
        coll.create_search_index(SearchIndexModel(definition=definition, name=name, type="search"))
        print(f"{coll.name}.{name}: created")


def wait_ready(coll, name: str, timeout_s: int = 180) -> bool:
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        idx = next((i for i in coll.list_search_indexes(name)), None)
        if idx and idx.get("queryable") and idx.get("status") in ("READY", "STEADY", None):
            print(f"{coll.name}.{name}: queryable after {time.time() - t0:.0f} s (status {idx.get('status')})")
            return True
        time.sleep(2)
    print(f"{coll.name}.{name}: NOT queryable after {timeout_s} s")
    return False


def main() -> None:
    db = get_db("writer")
    for c, n, d in INDEXES:
        ensure(db[c], n, d)
    ok = all(wait_ready(db[c], n) for c, n, _ in INDEXES)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
