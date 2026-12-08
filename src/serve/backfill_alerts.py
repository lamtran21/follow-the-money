"""Test alerts for Q6 and the dashboard until the streaming job (W4) fills aml.alerts.

Batch replay in DuckDB of the stream's match rule over the Bybit subgraph edges in a time window:
  GRAPH_HIT  an edge side (from or to) is on the graph watchlist with hop >= 1
  LIST_HIT   an edge side is a listed seed and event_time >= list_date (effective dating)
PASS_THROUGH is left to the stream (Q8). Each alert row: tx_hash, address, alert_type, source='replay',
event_time, matched_side, counterparty, amount, asset_symbol, embedded watchlist snapshot.

Writes the alert set to Parquet (data/serve/alerts_batch_replay.parquet, the DuckDB side of the Q6 check)
and upserts the same rows into aml.alerts with loaded_by='w5_batch_replay' and _id = tx_hash:address:alert_type
(the stream's key), so the stream's own upserts merge with them.

    python src/serve/backfill_alerts.py                       # Feb 21 14:00 -> Feb 23 00:00 UTC
    python src/serve/backfill_alerts.py --clear               # remove only these test alerts
"""
from __future__ import annotations

import argparse
import datetime as dt
import sys
from pathlib import Path

import duckdb
import pandas as pd
from pymongo import UpdateOne

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.serve.mongo_conn import ROOT, get_db  # noqa: E402

PQ = ROOT / "data" / "parquet"
OUT = ROOT / "data" / "serve" / "alerts_batch_replay.parquet"
TAG = "w5_batch_replay"


def build(start: str, end: str) -> pd.DataFrame:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    return con.execute(f"""
      WITH e AS (SELECT * FROM read_parquet('{(PQ / 'subgraph_edges.parquet').as_posix()}')
                 WHERE block_timestamp >= TIMESTAMPTZ '{start}' AND block_timestamp < TIMESTAMPTZ '{end}'),
      sides AS (SELECT tx_hash, block_timestamp, block_number, 'from' AS matched_side, from_address AS address,
                       to_address AS counterparty, amount, asset, asset_symbol FROM e
                UNION ALL
                SELECT tx_hash, block_timestamp, block_number, 'to', to_address, from_address, amount, asset,
                       asset_symbol FROM e),
      wl AS (SELECT * FROM read_parquet('{(PQ / 'watchlist.parquet').as_posix()}')),
      sd AS (SELECT * FROM read_parquet('{(PQ / 'seeds.parquet').as_posix()}')),
      g AS (SELECT s.*, 'GRAPH_HIT' AS alert_type, wl.risk_score, wl.hop, wl.seed_category AS category,
                   wl.seed_source, wl.ppr
            FROM sides s JOIN wl USING (address) WHERE wl.hop >= 1),
      l AS (SELECT s.*, 'LIST_HIT' AS alert_type, 1.0 AS risk_score, 0 AS hop, sd.category,
                   sd.source AS seed_source, NULL::DOUBLE AS ppr
            FROM sides s JOIN sd USING (address)
            WHERE s.block_timestamp >= CAST(sd.list_date AS TIMESTAMPTZ)),
      a AS (SELECT * FROM g UNION ALL SELECT * FROM l)
      -- one alert per (tx_hash, address, alert_type): keep the largest transfer in the tx
      SELECT * EXCLUDE (rk) FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY tx_hash, address, alert_type ORDER BY amount DESC,
                                     matched_side, counterparty) rk FROM a) WHERE rk = 1
      ORDER BY block_timestamp""").df()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2025-02-21 14:00:00+00")
    ap.add_argument("--end", default="2025-02-23 00:00:00+00")
    ap.add_argument("--clear", action="store_true")
    args = ap.parse_args()
    db = get_db("writer")
    if args.clear:
        print(f"deleted {db.alerts.delete_many({'loaded_by': TAG}).deleted_count} test alerts")
        return
    df = build(args.start, args.end)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    df.rename(columns={"block_timestamp": "event_time"}).to_parquet(OUT, index=False)
    now = dt.datetime.now(dt.timezone.utc)
    ops = []
    for r in df.itertuples(index=False):
        aid = f"{r.tx_hash}:{r.address}:{r.alert_type}"
        doc = {"alert_id": aid, "tx_hash": r.tx_hash, "address": r.address, "alert_type": r.alert_type,
               "source": "replay", "event_time": r.block_timestamp.to_pydatetime(), "block_number": int(r.block_number),
               "matched_side": r.matched_side, "counterparty": r.counterparty, "amount": float(r.amount),
               "asset": r.asset, "asset_symbol": r.asset_symbol, "latency_s": None, "loaded_by": TAG,
               "watchlist": {"address": r.address, "risk_score": float(r.risk_score), "hop": int(r.hop),
                             "category": r.category, "seed_source": r.seed_source,
                             "ppr": None if pd.isna(r.ppr) else float(r.ppr)}}
        ops.append(UpdateOne({"_id": aid}, {"$set": doc, "$setOnInsert": {"written_at": now}}, upsert=True))
    res = db.alerts.bulk_write(ops, ordered=False) if ops else None
    print(f"alerts {args.start} -> {args.end}: {len(df):,} rows "
          f"({df.alert_type.value_counts().to_dict()}); parquet {OUT.relative_to(ROOT)}; "
          f"mongo upserted={res.upserted_count if res else 0} modified={res.modified_count if res else 0}")


if __name__ == "__main__":
    main()
