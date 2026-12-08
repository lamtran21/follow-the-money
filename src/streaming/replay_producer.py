"""Replay an edges Parquet file into Kafka topic eth.transfers in event-time order.

    python src/streaming/replay_producer.py data/stream/synthetic/edges.parquet \
        --speedup 600 --max-rows 5000

Pacing: the gap between consecutive rows' block_timestamp is divided by
--speedup (0 = as fast as possible). --rebase-to-now shifts event times so the
first row is "now"; that makes processing-time minus event-time a meaningful
end-to-end latency for historical replays (e.g. the Bybit window).

Message key = tx_hash (idempotent downstream upserts); value = JSON edge.
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import pandas as pd
from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parent))
from edge_schema import DEFAULT_BOOTSTRAP, EDGE_COLUMNS, TOPIC, edge_to_json  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("parquet", help="edges Parquet file or directory")
    ap.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--speedup", type=float, default=60.0, help="event-time speedup; 0 = no pacing")
    ap.add_argument("--max-rows", type=int, default=None)
    ap.add_argument("--rebase-to-now", action="store_true", help="shift event times so first row = now")
    ap.add_argument("--report-every", type=int, default=1000)
    args = ap.parse_args()

    df = pd.read_parquet(args.parquet, columns=EDGE_COLUMNS)
    missing = set(EDGE_COLUMNS) - set(df.columns)
    if missing:
        sys.exit(f"edges file missing columns: {sorted(missing)}")
    df["block_timestamp"] = pd.to_datetime(df["block_timestamp"], utc=True)
    df = df.sort_values(["block_timestamp", "block_number"], kind="stable")
    if args.max_rows:
        df = df.head(args.max_rows)
    if df.empty:
        sys.exit("no rows to replay")

    t0_event = df["block_timestamp"].iloc[0]
    if args.rebase_to_now:
        shift = pd.Timestamp.now(tz="UTC") - t0_event
        df["block_timestamp"] = df["block_timestamp"] + shift
        t0_event = df["block_timestamp"].iloc[0]

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "enable.idempotence": True,
        "linger.ms": 5,
        "compression.type": "lz4",
    })
    errors = 0

    def on_delivery(err, _msg):
        nonlocal errors
        if err is not None:
            errors += 1
            if errors <= 5:
                print(f"delivery error: {err}", file=sys.stderr)

    offsets_s = (df["block_timestamp"] - t0_event).dt.total_seconds().to_numpy()
    records = df.to_dict("records")
    wall0 = time.perf_counter()
    n = len(records)
    print(f"replaying {n:,} rows to {args.topic} @ {args.bootstrap} speedup={args.speedup} "
          f"(event span {offsets_s[-1]:.0f}s -> ~{offsets_s[-1] / args.speedup if args.speedup else 0:.1f}s wall)")
    for i, rec in enumerate(records):
        if args.speedup > 0:
            target = wall0 + offsets_s[i] / args.speedup
            delay = target - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
        while True:
            try:
                producer.produce(args.topic, key=rec["tx_hash"].encode(), value=edge_to_json(rec),
                                 on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        if args.report_every and (i + 1) % args.report_every == 0:
            el = time.perf_counter() - wall0
            print(f"  {i + 1:,}/{n:,} sent  {(i + 1) / el:,.0f} rows/s")
    producer.flush(30)
    el = time.perf_counter() - wall0
    print(f"done: {n:,} rows in {el:.2f}s ({n / el:,.0f} rows/s), delivery errors={errors}")
    if errors:
        sys.exit(1)


if __name__ == "__main__":
    main()
