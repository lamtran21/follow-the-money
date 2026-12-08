"""Q8: stream pass-through detection (Spark Structured Streaming, stream-stream join).

Question  Live: which unlisted wallet W receives an asset from a watchlist or listed wallet
          and forwards 95-105% of that amount of the same asset within 60 minutes?
Store     Kafka eth.transfers / eth.transfers.replay -> Spark Structured Streaming
          (query `passthrough_<source>` in src/streaming/spark_score_stream.py) ->
          MongoDB aml.alerts (alert_type PASS_THROUGH) + Parquet gold/alerts.
          Join: inflow side (from in S, to not in S and not a known contract, watermark on
          i_time) INNER JOIN outflow side (from not in S, watermark on o_time) ON
          o_from = i_to AND o_asset = i_asset AND o_tx <> i_tx AND
          o_time BETWEEN i_time AND i_time + 60 min AND o_amount BETWEEN 0.95 and 1.05 x i_amount.
          S = watchlist (all hops) + label lists. Alert key = (out tx_hash, W, PASS_THROUGH).
Check     Replay of Bybit Feb 21-28 2025 edges (data/parquet/edges_raw.parquet) with S = the
          day-0 lists (watchlist hop 0 + seeds.csv). The stream result (Parquet gold/alerts,
          q=passthrough) must equal, key for key, the same join run in batch in DuckDB
          (src/streaming/check_replay.py passthrough_sql). Result: queries/results/Q8.json.
Cost      Local Docker, Spark local[*] (apache/spark:3.5.3-python3). Runtime and counts in
          docs/results/w4_streaming.md. No cloud cost.

Run the stream side (see src/streaming/README.md), then:
    python queries/q8_stream_passthrough.py --out data/stream/q8 \\
        --watchlist data/stream/q8/watchlist_hop0.parquet
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "streaming"))
from check_replay import passthrough_sql, setup  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--edges", default=str(ROOT / "data/parquet/edges_raw.parquet"))
    ap.add_argument("--start", default="2025-02-21")
    ap.add_argument("--end", default="2025-03-01")
    ap.add_argument("--watchlist", default=str(ROOT / "data/stream/q8/watchlist_hop0.parquet"))
    ap.add_argument("--labels", default=str(ROOT / "data/seeds/seeds.csv"))
    ap.add_argument("--contracts", default=str(ROOT / "data/parquet/contract_flags.parquet"))
    ap.add_argument("--out", default=str(ROOT / "data/stream/q8"), help="spark_score_stream --out of the Q8 run")
    ap.add_argument("--source", default="replay")
    ap.add_argument("--result", default=str(ROOT / "queries/results/Q8.json"))
    args = ap.parse_args()

    t0 = time.time()
    con = duckdb.connect()
    setup(con, args.edges, args.start, args.end, args.watchlist, args.labels, args.contracts)
    con.execute(f"CREATE TEMP TABLE batch AS {passthrough_sql()}")
    t_batch = time.time() - t0
    glob = f"{args.out}/gold/alerts/source={args.source}/q=passthrough/*/*.parquet"
    con.execute(f"""CREATE TEMP TABLE stream AS SELECT DISTINCT tx_hash, address, alert_type
                    FROM read_parquet('{glob}', hive_partitioning=false)""")
    q = lambda sql: con.execute(sql).fetchall()[0][0]  # noqa: E731
    res = {
        "question": "unlisted wallet receives from watchlist/list wallet, forwards 95-105% within 60 min",
        "edges_replayed": q("SELECT count(*) FROM e"),
        "S_size": q("SELECT count(*) FROM s"),
        "batch_duckdb_alerts": q("SELECT count(*) FROM batch"),
        "batch_duckdb_wallets": q("SELECT count(DISTINCT address) FROM batch"),
        "stream_spark_alerts": q("SELECT count(*) FROM stream"),
        "stream_spark_wallets": q("SELECT count(DISTINCT address) FROM stream"),
        "batch_minus_stream": q("SELECT count(*) FROM (SELECT * FROM batch EXCEPT SELECT * FROM stream)"),
        "stream_minus_batch": q("SELECT count(*) FROM (SELECT * FROM stream EXCEPT SELECT * FROM batch)"),
        "batch_runtime_s": round(t_batch, 2),
    }
    pq_detail = f"""SELECT passthrough.dwell_s AS dwell_s, passthrough.ratio AS ratio
                    FROM read_parquet('{glob}', hive_partitioning=false)"""
    res["stream_dwell_s_median"] = q(f"SELECT median(dwell_s) FROM ({pq_detail})")
    res["stream_ratio_median"] = q(f"SELECT median(ratio) FROM ({pq_detail})")
    res["equal"] = res["batch_minus_stream"] == 0 and res["stream_minus_batch"] == 0
    con.execute(f"""COPY (SELECT * FROM batch ORDER BY address, tx_hash)
                    TO '{Path(args.result).with_name('Q8_batch_alerts.csv').as_posix()}' (HEADER)""")
    Path(args.result).write_text(json.dumps(res, indent=2, default=str))
    print(json.dumps(res, indent=2, default=str))


if __name__ == "__main__":
    main()
