"""Summarize a stream run from MongoDB (aml.alerts, aml.stream_metrics) and the listener metrics file.

    python src/streaming/summarize_stream.py --source live --since 2026-12-08T20:49 \\
        --listener-metrics data/stream/live_metrics.jsonl --json data/stream/live_summary.json

Latency definitions (all end at the MongoDB write):
  alerts         ingest_to_write_s = written_at - Kafka ingest timestamp, per alert
                 latency_s         = written_at - block timestamp, per alert
  stream_metrics ingest_to_write_s per archive micro-batch (p50 / p95 / max over its edges),
                 the write being the bronze Parquet commit plus the metrics document insert
"""
from __future__ import annotations

import argparse
import datetime as dt
import json

import numpy as np
from pymongo import MongoClient

WRITER = "w4_spark_score_stream"


def pct(xs, qs=(50, 95, 99)):
    xs = [x for x in xs if x is not None]
    if not xs:
        return None
    a = np.asarray(xs, dtype=float)
    return {**{f"p{q}": round(float(np.percentile(a, q)), 3) for q in qs},
            "max": round(float(a.max()), 3), "n": len(xs)}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mongo-uri", default="mongodb://localhost:27017/?directConnection=true")
    ap.add_argument("--db", default="aml")
    ap.add_argument("--source", default="live")
    ap.add_argument("--since", default=None, help="UTC ISO time; only docs written after it")
    ap.add_argument("--until", default=None)
    ap.add_argument("--listener-metrics", default=None)
    ap.add_argument("--json", default=None)
    args = ap.parse_args()

    db = MongoClient(args.mongo_uri)[args.db]
    w = {}
    if args.since:
        w["$gte"] = dt.datetime.fromisoformat(args.since)
    if args.until:
        w["$lt"] = dt.datetime.fromisoformat(args.until)
    flt = {"source": args.source, "first_batch_id": {"$exists": True}}
    if w:
        flt["written_at"] = w
    alerts = list(db.alerts.find(flt, {"alert_type": 1, "address": 1, "ingest_to_write_s": 1,
                                       "latency_s": 1, "watchlist": 1, "labels": 1}))
    out = {"source": args.source, "alerts_total": len(alerts)}
    out["alerts_by_type"] = {t: sum(a["alert_type"] == t for a in alerts)
                             for t in ("LIST_HIT", "GRAPH_HIT", "PASS_THROUGH")}
    out["alert_distinct_addresses"] = len({a["address"] for a in alerts})
    out["alert_ingest_to_write_s"] = pct([a.get("ingest_to_write_s") for a in alerts])
    out["alert_event_to_write_s"] = pct([a.get("latency_s") for a in alerts])
    top = {}
    for a in alerts:
        top[a["address"]] = top.get(a["address"], 0) + 1
    out["top_alert_addresses"] = sorted(top.items(), key=lambda kv: -kv[1])[:5]

    mflt = {"source": args.source, "query": "archive"}
    if w:
        mflt["written_at"] = w
    m = list(db.stream_metrics.find(mflt))
    out["archive_batches"] = len(m)
    out["archive_edges"] = sum(d["n_edges"] for d in m)
    # edge-weighted: repeat each batch's p50 by its edge count (batches hold one block each when live)
    out["archive_ingest_to_write_s_batch_p50"] = pct([d["ingest_to_write_s"]["p50"] for d in m])
    out["archive_ingest_to_write_s_batch_max"] = pct([d["ingest_to_write_s"]["max"] for d in m])
    out["archive_event_to_write_s_batch_p50"] = pct([d["event_to_write_s"]["p50"] for d in m])

    if args.listener_metrics:
        rows = [json.loads(x) for x in open(args.listener_metrics) if x.strip()]
        if rows:
            last = rows[-1]
            out["listener"] = {k: last[k] for k in last if k not in ("window_s",)}
            out["listener"]["blocks_per_min_mean"] = round(float(np.mean([r["blocks_per_min"] for r in rows])), 2)
            out["listener"]["edges_per_min_mean"] = round(float(np.mean([r["edges_per_min"] for r in rows])), 1)
            lags = [r["lag_mean_s"] for r in rows if r["lag_mean_s"] is not None]
            out["listener"]["head_lag_mean_s"] = round(float(np.mean(lags)), 2) if lags else None
            out["listener"]["head_lag_max_s"] = max(r["lag_max_s"] or 0 for r in rows)
    print(json.dumps(out, indent=2, default=str))
    if args.json:
        with open(args.json, "w") as f:
            json.dump(out, f, indent=2, default=str)


if __name__ == "__main__":
    main()
