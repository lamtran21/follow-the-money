"""Stream ask-it-twice: alerts in MongoDB (MQL) == alerts in the Parquet archive (DuckDB)
== alerts recomputed in batch (DuckDB) over the same replayed edges.

    python src/streaming/check_replay.py --edges data/parquet/edges_raw.parquet \\
        --start 2025-02-21 --end 2025-03-01 --out data/stream/v2 --json data/stream/replay_check.json

The batch side applies the same rules as spark_score_stream.py:
  LIST_HIT     edge from/to address on a label list and block_timestamp >= list_date (min over sources)
  GRAPH_HIT    edge from/to address on the watchlist with hop >= 1 and is_contract false
  PASS_THROUGH inflow from S_src (watchlist non-contracts + lists) to W not in S and not a known contract, amount > 0;
               outflow from W of the same asset, other tx, 0 <= dt <= 60 min, 95-105% of the inflow
Key = (tx_hash, address, alert_type). Counts are distinct keys.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[2]
WRITER = "w4_spark_score_stream"


def setup(con, edges: str, start: str | None, end: str | None, watchlist: str, labels: str,
          contracts: str | None, list_dating: bool = True, include_contracts: bool = False) -> None:
    where = []
    if start:
        where.append(f"block_timestamp >= TIMESTAMPTZ '{start} 00:00:00+00'")
    if end:
        where.append(f"block_timestamp < TIMESTAMPTZ '{end} 00:00:00+00'")
    w = ("WHERE " + " AND ".join(where)) if where else ""
    con.execute("SET TimeZone='UTC'")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE e AS
        SELECT tx_hash, block_timestamp AS t, lower(from_address) AS f, lower(to_address) AS r,
               asset, amount FROM read_parquet('{edges}') {w}""")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE wl AS
        SELECT lower(address) AS address, any_value(hop) AS hop, bool_or(coalesce(is_contract, false)) AS is_contract
        FROM read_parquet('{watchlist}') GROUP BY 1""")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE lab AS
        SELECT lower(trim(address)) AS address, min(CAST(list_date AS TIMESTAMPTZ)) AS eff
        FROM read_csv_auto('{labels}', header=true, all_varchar=true)
        WHERE regexp_full_match(lower(trim(address)), '0x[0-9a-f]{{40}}') GROUP BY 1""")
    con.execute("CREATE OR REPLACE TEMP TABLE s AS SELECT address FROM wl UNION SELECT address FROM lab")
    nc = "" if include_contracts else "WHERE NOT is_contract"
    con.execute(f"""CREATE OR REPLACE TEMP TABLE s_src AS SELECT address FROM s
        EXCEPT SELECT address FROM wl {'WHERE false' if include_contracts else 'WHERE is_contract'}""")
    cf = (f"UNION SELECT lower(address) FROM read_parquet('{contracts}') WHERE is_contract"
          if contracts else "")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE blocked AS
        SELECT address FROM s {cf} UNION SELECT address FROM wl WHERE is_contract""")
    eff = "l.eff" if list_dating else "TIMESTAMPTZ '1970-01-01 00:00:00+00'"
    con.execute(f"""CREATE OR REPLACE TEMP TABLE expected AS
        WITH k AS (SELECT tx_hash, t, f AS address FROM e UNION ALL SELECT tx_hash, t, r FROM e)
        SELECT DISTINCT k.tx_hash, k.address, 'GRAPH_HIT' AS alert_type
          FROM k JOIN (SELECT * FROM wl {nc}) w USING (address) WHERE w.hop >= 1
        UNION
        SELECT DISTINCT k.tx_hash, k.address, 'LIST_HIT'
          FROM k JOIN lab l USING (address) WHERE k.t >= {eff}
        UNION
        SELECT * FROM ({passthrough_sql()})""")


def passthrough_sql(window_min: int = 60, lo: float = 0.95, hi: float = 1.05) -> str:
    """Batch twin of the Q8 stream-stream join. Needs temp tables e, s, blocked."""
    return f"""
        SELECT DISTINCT o.tx_hash, o.f AS address, 'PASS_THROUGH' AS alert_type
        FROM e i
        JOIN e o ON o.f = i.r AND o.asset = i.asset AND o.tx_hash <> i.tx_hash
                AND o.t >= i.t AND o.t <= i.t + INTERVAL {window_min} MINUTE
                AND o.amount >= i.amount * {lo} AND o.amount <= i.amount * {hi}
        WHERE i.f IN (SELECT address FROM s_src)
          AND i.r NOT IN (SELECT address FROM blocked)
          AND i.amount > 0
          AND o.f NOT IN (SELECT address FROM s)"""


def stream_parquet(con, out: str, source: str) -> None:
    glob = f"{out}/gold/alerts/source={source}/*/*/*.parquet"
    con.execute(f"""CREATE OR REPLACE TEMP TABLE pq AS
        SELECT tx_hash, address, alert_type, count(*) AS n_rows
        FROM read_parquet('{glob}', hive_partitioning=false) GROUP BY ALL""")


def mongo_keys(uri: str, db: str, source: str) -> tuple[list[tuple], dict]:
    from pymongo import MongoClient

    coll = MongoClient(uri, serverSelectionTimeoutMS=10_000)[db]["alerts"]
    flt = {"source": source, "writer": WRITER}
    by_type = {d["_id"]: d["n"] for d in coll.aggregate(
        [{"$match": flt}, {"$group": {"_id": "$alert_type", "n": {"$sum": 1}}}])}
    keys = [(d["tx_hash"], d["address"], d["alert_type"])
            for d in coll.find(flt, {"tx_hash": 1, "address": 1, "alert_type": 1})]
    return keys, by_type


def compare(con, mongo_uri: str | None, db: str, source: str) -> dict:
    res = {"expected_batch_duckdb": dict(con.execute(
        "SELECT alert_type, count(*) FROM expected GROUP BY 1 ORDER BY 1").fetchall()),
        "parquet_archive_duckdb": dict(con.execute(
            "SELECT alert_type, count(*) FROM pq GROUP BY 1 ORDER BY 1").fetchall()),
        "parquet_rows_with_dups": con.execute("SELECT coalesce(sum(n_rows),0) FROM pq").fetchall()[0][0]}
    res["expected_minus_parquet"] = con.execute(
        "SELECT count(*) FROM (SELECT * FROM expected EXCEPT SELECT tx_hash, address, alert_type FROM pq)").fetchall()[0][0]
    res["parquet_minus_expected"] = con.execute(
        "SELECT count(*) FROM (SELECT tx_hash, address, alert_type FROM pq EXCEPT SELECT * FROM expected)").fetchall()[0][0]
    if mongo_uri:
        keys, by_type = mongo_keys(mongo_uri, db, source)
        res["mongo_mql"] = dict(sorted(by_type.items()))
        con.execute("CREATE OR REPLACE TEMP TABLE mk (tx_hash VARCHAR, address VARCHAR, alert_type VARCHAR)")
        if keys:
            con.executemany("INSERT INTO mk VALUES (?, ?, ?)", keys)
        res["expected_minus_mongo"] = con.execute(
            "SELECT count(*) FROM (SELECT * FROM expected EXCEPT SELECT * FROM mk)").fetchall()[0][0]
        res["mongo_minus_expected"] = con.execute(
            "SELECT count(*) FROM (SELECT * FROM mk EXCEPT SELECT * FROM expected)").fetchall()[0][0]
    tot = {k: sum(v.values()) for k, v in res.items() if isinstance(v, dict)}
    res["totals"] = tot
    res["all_equal"] = (len(set(tot.values())) == 1
                        and all(res[k] == 0 for k in res if "_minus_" in k))
    return res


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--edges", default=str(ROOT / "data/parquet/edges_raw.parquet"))
    ap.add_argument("--start", default="2025-02-21")
    ap.add_argument("--end", default="2025-03-01")
    ap.add_argument("--watchlist", default=str(ROOT / "data/parquet/watchlist.parquet"))
    ap.add_argument("--labels", default=str(ROOT / "data/seeds/seeds.csv"))
    ap.add_argument("--contracts", default=str(ROOT / "data/parquet/contract_flags.parquet"))
    ap.add_argument("--out", default=str(ROOT / "data/stream/v2"), help="spark_score_stream --out")
    ap.add_argument("--source", default="replay")
    ap.add_argument("--mongo-uri", default="mongodb://localhost:27017/?directConnection=true")
    ap.add_argument("--mongo-db", default="aml")
    ap.add_argument("--json", default=None)
    args = ap.parse_args()

    con = duckdb.connect()
    setup(con, args.edges, args.start, args.end, args.watchlist, args.labels, args.contracts)
    print("replayed edges:", con.execute("SELECT count(*) FROM e").fetchall()[0][0])
    stream_parquet(con, args.out, args.source)
    res = compare(con, args.mongo_uri or None, args.mongo_db, args.source)
    print(json.dumps(res, indent=2, default=str))
    if args.json:
        Path(args.json).write_text(json.dumps(res, indent=2, default=str))


if __name__ == "__main__":
    main()
