"""Summarize Parquet alerts written by spark_score_stream.py (latency, counts).

    python src/streaming/summarize_alerts.py [--alerts data/stream/alerts]
"""
from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--alerts", default=str(ROOT / "data/stream/alerts"))
    ap.add_argument("--counts", default=str(ROOT / "data/stream/alert_counts_5m"))
    args = ap.parse_args()

    files = [p for p in Path(args.alerts).glob("*.parquet")]
    if not files:
        print("no alert files found")
        return
    a = pd.concat([pd.read_parquet(p) for p in files], ignore_index=True)
    print(f"alerts: {len(a):,} rows ({a.tx_hash.nunique():,} distinct tx) from {len(files)} files")
    print("by side:", a.matched_side.value_counts().to_dict())
    print("by category:", a.category.value_counts().to_dict())
    print("by hop:", a.hop.value_counts().sort_index().to_dict())
    for col in ("latency_s", "pipeline_latency_s"):
        q = a[col].quantile([0.5, 0.95, 0.99])
        print(f"{col}: p50={q[0.5]:.2f}s p95={q[0.95]:.2f}s p99={q[0.99]:.2f}s max={a[col].max():.2f}s")
    span = (a.kafka_ts.max() - a.kafka_ts.min()).total_seconds()
    print(f"kafka ingest span of alerted rows: {span:.1f}s")
    cf = list(Path(args.counts).glob("*.parquet"))
    if cf:
        c = pd.concat([pd.read_parquet(p) for p in cf]).sort_values(["window_start", "category"])
        print(f"\n5-min window counts finalized (watermark passed): {len(c)} rows")
        print(c.head(20).to_string(index=False))


if __name__ == "__main__":
    main()
