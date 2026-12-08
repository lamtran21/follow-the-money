"""EDA on the exported hop subgraph (DuckDB over Parquet). Prints facts and writes CSVs to data/eda/."""
from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parents[2]
PQ, OUT = ROOT / "data" / "parquet", ROOT / "data" / "eda"
T0 = "TIMESTAMPTZ '2025-02-21 14:16:11+00'"  # exploit transaction (findings F5)
ETHLIKE = "('ETH','WETH','stETH','wstETH','mETH','cmETH')"

con = duckdb.connect()
con.execute("SET TimeZone = 'UTC'")  # literals and output in UTC (local tz shifted results by 6 h)
for t in ["edges_raw", "subgraph_edges", "seeds", "contract_flags"]:
    con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{(PQ / f'{t}.parquet').as_posix()}')")
con.execute("""CREATE VIEW bseed AS SELECT address FROM seeds WHERE is_bybit_seed""")


def q(name, sql, show=12):
    df = con.execute(sql).df()
    df.to_csv(OUT / f"{name}.csv", index=False)
    print(f"\n== {name} ({len(df)} rows)")
    print(df.head(show).to_string(index=False))
    return df


# 1. Fan-out speed: first arrival of Bybit-lineage funds per wallet, hours since the exploit
q("fanout_first_arrival", f"""
WITH a AS (
  SELECT to_address AS address, MIN(hop) AS hop, MIN(block_timestamp) AS first_ts
  FROM subgraph_edges WHERE bybit_lineage AND to_address NOT IN (SELECT address FROM bseed)
  GROUP BY to_address)
SELECT address, hop, first_ts, date_diff('second', {T0}, first_ts) / 3600.0 AS hours_since_hack FROM a
ORDER BY first_ts""", show=3)
q("fanout_milestones", f"""
WITH a AS (
  SELECT to_address, MIN(block_timestamp) AS t FROM subgraph_edges
  WHERE bybit_lineage AND to_address NOT IN (SELECT address FROM bseed) GROUP BY 1)
SELECT h AS within_hours, COUNT(*) FILTER (date_diff('second', {T0}, t) <= h*3600) AS wallets_reached,
       (SELECT COUNT(*) FROM a) AS total
FROM a, (SELECT UNNEST([1, 6, 24, 72, 168, 432]) AS h) GROUP BY h ORDER BY h""")

# 2. Dwell time of hop-1 EOAs: first tainted inflow -> first outflow
q("dwell_hop1_eoa", f"""
WITH inflow AS (
  SELECT to_address AS address, MIN(block_timestamp) AS t_in,
         SUM(amount) FILTER (asset_symbol IN {ETHLIKE}) AS eth_in
  FROM edges_raw WHERE hop = 1 AND bybit_lineage GROUP BY 1),
outflow AS (
  SELECT from_address AS address, MIN(block_timestamp) AS t_out,
         SUM(amount) FILTER (asset_symbol IN {ETHLIKE}) AS eth_out, COUNT(DISTINCT to_address) AS n_recv
  FROM edges_raw WHERE hop = 2 GROUP BY 1)
SELECT i.address, c.is_contract, i.eth_in, o.eth_out, o.n_recv,
       date_diff('second', i.t_in, o.t_out) / 3600.0 AS dwell_hours,
       o.eth_out / NULLIF(i.eth_in, 0) AS out_in_ratio
FROM inflow i JOIN contract_flags c USING (address) LEFT JOIN outflow o USING (address)
WHERE i.address NOT IN (SELECT address FROM seeds)""", show=3)
q("dwell_summary", """
SELECT is_contract, COUNT(*) AS wallets, COUNT(dwell_hours) AS forwarded_in_window,
       ROUND(quantile_cont(dwell_hours, 0.5), 2) AS median_dwell_h,
       ROUND(quantile_cont(dwell_hours, 0.9), 1) AS p90_dwell_h,
       ROUND(quantile_cont(out_in_ratio, 0.5), 3) AS median_out_in,
       ROUND(AVG(CASE WHEN out_in_ratio BETWEEN 0.95 AND 1.05 THEN 1 ELSE 0 END), 3) AS share_ratio_0_95_1_05
FROM read_csv_auto('""" + (OUT / "dwell_hop1_eoa.csv").as_posix() + """') GROUP BY 1""")

# 3. Value concentration among hop-1 wallets (tainted ETH-eq received)
q("concentration_hop1", f"""
WITH v AS (
  SELECT to_address, SUM(amount) AS eth_in FROM edges_raw
  WHERE hop = 1 AND bybit_lineage AND asset_symbol IN {ETHLIKE}
    AND to_address NOT IN (SELECT address FROM seeds) GROUP BY 1),
r AS (SELECT eth_in, ROW_NUMBER() OVER (ORDER BY eth_in DESC) AS rk, COUNT(*) OVER () AS n,
             SUM(eth_in) OVER () AS tot FROM v)
SELECT k AS top_k_wallets, ROUND(SUM(eth_in) FILTER (rk <= k) / ANY_VALUE(tot), 3) AS share_of_eth, ANY_VALUE(n) AS n_wallets
FROM r, (SELECT UNNEST([1, 10, 24, 50, 100, 500]) AS k) GROUP BY k ORDER BY k""")

# 4. Typical transfer sizes (round-number structuring)
q("hop1_amount_modes", f"""
SELECT ROUND(amount, 0) AS eth_amount, COUNT(*) AS n FROM edges_raw
WHERE hop = 1 AND bybit_lineage AND asset_symbol = 'ETH' GROUP BY 1 ORDER BY n DESC LIMIT 10""")

# 5. Hop-1 from FBI seeds vs exploiter: is the FBI list downstream of the exploiter?
q("exploiter_to_fbi", """
SELECT s2.source AS receiver_list, COUNT(DISTINCT e.to_address) AS wallets, ROUND(SUM(e.amount), 1) AS amount
FROM edges_raw e JOIN seeds s1 ON e.from_address = s1.address AND s1.source = 'public_reporting_onchain_verified'
LEFT JOIN seeds s2 ON e.to_address = s2.address GROUP BY 1""")

# 6. Where did hop-2 money land? contracts (exits: DEX, bridges, exchanges) vs EOAs
q("hop2_destinations", f"""
SELECT c.is_contract AS dest_is_contract, COUNT(DISTINCT e.to_address) AS wallets,
       ROUND(SUM(e.amount) FILTER (e.asset_symbol IN {ETHLIKE}), 0) AS eth_eq
FROM subgraph_edges e JOIN contract_flags c ON e.to_address = c.address
WHERE e.hop = 2 AND e.bybit_lineage GROUP BY 1""")
q("hop2_top_contract_dest", f"""
SELECT e.to_address, ROUND(SUM(e.amount) FILTER (e.asset_symbol IN {ETHLIKE}), 1) AS eth_eq, COUNT(*) AS n,
       COUNT(DISTINCT e.from_address) AS senders
FROM subgraph_edges e JOIN contract_flags c ON e.to_address = c.address
WHERE e.hop = 2 AND e.bybit_lineage AND c.is_contract GROUP BY 1 ORDER BY eth_eq DESC LIMIT 10""")
