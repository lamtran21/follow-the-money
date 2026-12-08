"""Ask-it-twice, method 2: recompute the key number in DuckDB with a recursive CTE.

Independent of the BigQuery staging logic: it ignores the stored `hop` column, walks raw edges
from the Bybit seeds with a time-respecting recursive path search, and re-applies the pruning rules
(no expansion through seeds, contracts, or hubs). Same input extraction, different algorithm.
"""
from pathlib import Path
import duckdb

PQ = Path(__file__).resolve().parents[2] / "data" / "parquet"
con = duckdb.connect()
con.execute("SET TimeZone = 'UTC'")  # literals and output in UTC (local tz shifted results by 6 h)
for t in ["edges_raw", "seeds", "contract_flags", "hop1_hubs"]:
    con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{(PQ / f'{t}.parquet').as_posix()}')")

SQL = """
WITH RECURSIVE
blocked AS (                       -- wallets we never expand through at depth >= 1
  SELECT address FROM seeds
  UNION SELECT address FROM contract_flags WHERE is_contract
  UNION SELECT address FROM hop1_hubs
),
walk(address, depth, arrive_ts) AS (
  SELECT address, 0, TIMESTAMPTZ '2025-02-21 00:00:00+00' FROM seeds WHERE is_bybit_seed
  UNION ALL
  SELECT e.to_address, w.depth + 1, e.block_timestamp
  FROM walk w
  JOIN edges_raw e ON e.from_address = w.address AND e.block_timestamp >= w.arrive_ts
  WHERE w.depth < 2
    AND (w.depth = 0 OR w.address NOT IN (SELECT address FROM blocked))
    AND e.to_address <> '0x0000000000000000000000000000000000000000'
),
lvl AS (
  SELECT address, MIN(depth) AS hop FROM walk
  WHERE depth >= 1 AND address NOT IN (SELECT address FROM seeds WHERE is_bybit_seed)
  GROUP BY address
)
SELECT COUNT(*) AS wallets_within_2_hops, COUNT(*) FILTER (hop = 1) AS at_hop1,
       COUNT(*) FILTER (hop = 2) AS at_hop2
FROM lvl
"""
if __name__ == "__main__":
    print(con.execute(SQL).df().to_string(index=False))
