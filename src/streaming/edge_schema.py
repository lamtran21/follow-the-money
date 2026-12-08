"""Shared edge / watchlist schema contract for the streaming pipeline.

The batch side (src/batch) writes edge Parquet files with exactly EDGE_COLUMNS;
the replay producer and live listener publish one JSON object per edge to Kafka
with the same field names. block_timestamp travels as an ISO-8601 UTC string.
"""
from __future__ import annotations

import datetime as dt
import json
import math

TOPIC = "eth.transfers"
REPLAY_TOPIC = "eth.transfers.replay"
DEFAULT_BOOTSTRAP = "localhost:19092"

EDGE_COLUMNS = [
    "tx_hash",          # str
    "block_timestamp",  # timestamp UTC
    "block_number",     # int
    "from_address",     # str, lowercase 0x
    "to_address",       # str, lowercase 0x
    "asset",            # 'ETH' or lowercase token contract address
    "asset_symbol",     # str
    "amount",           # float, human units
    "source_table",     # 'traces' | 'token_transfers' | 'live_block'
]

# Optional fields. Sent when known; Spark reads them as nullable.
#   edge_id    memo Section 4: tx_hash + ':' + (trace_address or 'log' + log_index).
#              Live top-level ETH = root call, trace_address '' -> 'tx_hash:'.
#              Live token log     -> 'tx_hash:log<idx>'.
#              Replay rows without trace/log ids -> 'tx_hash:r<n>' (n = ordinal in tx).
#   block_hash lets silver drop edges from orphaned (reorged) blocks.
OPTIONAL_COLUMNS = ["edge_id", "block_hash"]

WATCHLIST_COLUMNS = ["address", "risk_score", "hop", "seed_category", "seed_source"]


def ts_to_iso(ts) -> str:
    """Render a pandas/py datetime (naive = UTC) as ISO-8601 with millis + Z."""
    if hasattr(ts, "to_pydatetime"):
        ts = ts.to_pydatetime()
    if ts.tzinfo is not None:
        ts = ts.astimezone(dt.timezone.utc).replace(tzinfo=None)
    return ts.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts.microsecond // 1000:03d}Z"


def edge_to_json(rec: dict) -> bytes:
    """Serialize one edge dict to compact UTF-8 JSON (NaN -> null)."""
    out = {}
    for c in EDGE_COLUMNS + [c for c in OPTIONAL_COLUMNS if rec.get(c) is not None]:
        v = rec.get(c)
        if c == "block_timestamp" and v is not None:
            v = ts_to_iso(v)
        elif isinstance(v, float) and math.isnan(v):
            v = None
        elif c == "block_number" and v is not None:
            v = int(v)
        out[c] = v
    return json.dumps(out, separators=(",", ":")).encode("utf-8")
