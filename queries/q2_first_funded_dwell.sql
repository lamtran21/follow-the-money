-- Q2. First-funded dwell and out/in for the Bybit hop-1 wallets, with BigQuery window functions.
-- Question: for each EOA that received Bybit funds at hop 1 (Feb 21 - Mar 10 2025), when did the first
--           tainted inflow arrive, when did the first outflow leave, how long did the funds sit (dwell),
--           and what share of the ETH-like inflow went out again (out/in)?
-- Store:    BigQuery, over the December bronze copy (staging tables aml.bronze_edges_2025_02 / _03 written
--           by src/bronze/export_bigquery.py from queries/q1_bronze_export.sql), the November aml.seeds
--           (52 Bybit seeds, 2,705 total) and aml.contract_flags.
-- Method:   events per wallet (tainted inflows +, outflows -); MIN(...) OVER (PARTITION BY wallet) gives the
--           first tainted inflow; LEAD over the time-ordered events finds the next event after it; the
--           first outflow at or after the first inflow closes the dwell. Same rules as F16: ETH-like assets
--           only, outflows from hubs (> 500 distinct receivers in the window) dropped, zero address dropped.
-- Check:    F16 (DuckDB, src/eda/subgraph_eda.py): 2,368 hop-1 EOAs, all forwarded, median dwell 0.08 h,
--           p90 0.5 h, median out/in 1.000, 91.7% in 0.95-1.05.
-- Cost:     dry-run and billed GB in data/bq_cost_log.csv (label w1_q2_first_funded_dwell); result in
--           queries/results/Q2.csv.
WITH raw AS (
  SELECT * FROM `{PROJECT}.aml.bronze_edges_2025_02`
  UNION ALL SELECT * FROM `{PROJECT}.aml.bronze_edges_2025_03`
),
edges AS (
  SELECT from_address AS src, to_address AS dst, block_timestamp AS ts,
         CAST(SAFE_CAST(value_raw AS BIGNUMERIC) / 1e18 AS FLOAT64) AS amount,
         asset IN ('ETH', '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2', '0xae7ab96520de3a18e5e111b5eaab095312d7fe84',
                   '0x7f39c581f595b53c5cb19bd0b3f8da6c935e2ca0', '0xd5f7838f5c461feff7fe49ea5ebaf7728bb0adfa',
                   '0xe6829d9a7ee3040e1276fa75293bde931859e8fa') AS eth_like
  FROM raw
  WHERE block_timestamp >= '2025-02-21' AND block_timestamp < '2025-03-11'
),
hop1 AS (
  SELECT e.* FROM edges e JOIN `{PROJECT}.aml.seeds` s ON e.src = s.address AND s.is_bybit_seed
  WHERE e.dst != '0x0000000000000000000000000000000000000000'
    AND e.dst NOT IN (SELECT address FROM `{PROJECT}.aml.seeds`)
),
wallets AS (
  SELECT h.dst AS address FROM hop1 h
  JOIN `{PROJECT}.aml.contract_flags` c ON h.dst = c.address AND NOT c.is_contract
  GROUP BY h.dst
),
first_any AS (   -- first inflow from ANY seed (the November hop1_nodes.first_tainted_ts)
  SELECT e.dst AS address, MIN(e.ts) AS first_tainted_ts
  FROM edges e JOIN `{PROJECT}.aml.seeds` s ON e.src = s.address
  WHERE e.dst IN (SELECT address FROM wallets) GROUP BY e.dst
),
outs AS (
  SELECT e.* FROM edges e JOIN wallets w ON e.src = w.address
),
hubs AS (SELECT src FROM outs GROUP BY src HAVING COUNT(DISTINCT dst) > 500),
events AS (
  SELECT dst AS address, ts, 'in' AS dir, IF(eth_like, amount, 0) AS eth FROM hop1
  WHERE dst IN (SELECT address FROM wallets)
  UNION ALL
  SELECT src, ts, 'out', IF(eth_like, amount, 0) FROM outs
  WHERE src NOT IN (SELECT src FROM hubs) AND dst != '0x0000000000000000000000000000000000000000'
),
win AS (
  SELECT ev.*, f.first_tainted_ts,
         MIN(IF(dir = 'in', ts, NULL)) OVER (PARTITION BY ev.address) AS first_in_ts,
         LEAD(dir) OVER (PARTITION BY ev.address ORDER BY ts, dir) AS next_dir,
         LEAD(ts)  OVER (PARTITION BY ev.address ORDER BY ts, dir) AS next_ts
  FROM events ev JOIN first_any f USING (address)
),
per_wallet AS (
  SELECT address,
         ANY_VALUE(first_in_ts) AS first_in_ts,
         MIN(IF(dir = 'out' AND ts >= first_tainted_ts, ts, NULL)) AS first_out_ts,
         -- LEAD check: the event right after the first inflow (an outflow for pure pass-through wallets)
         ANY_VALUE(IF(dir = 'in' AND ts = first_in_ts, next_dir, NULL)) AS event_after_first_in,
         SUM(IF(dir = 'in', eth, 0)) AS eth_in,
         SUM(IF(dir = 'out' AND ts >= first_tainted_ts, eth, 0)) AS eth_out
  FROM win GROUP BY address
),
w AS (
  SELECT *, TIMESTAMP_DIFF(first_out_ts, first_in_ts, SECOND) / 3600.0 AS dwell_h,
         SAFE_DIVIDE(eth_out, eth_in) AS out_in
  FROM per_wallet
)
SELECT COUNT(*) AS wallets, COUNT(first_out_ts) AS forwarded_in_window,
       ROUND(APPROX_QUANTILES(dwell_h, 1000)[OFFSET(500)], 2) AS median_dwell_h,
       ROUND(APPROX_QUANTILES(dwell_h, 1000)[OFFSET(900)], 1) AS p90_dwell_h,
       ROUND(APPROX_QUANTILES(out_in, 1000)[OFFSET(500)], 3) AS median_out_in,
       ROUND(AVG(IF(out_in BETWEEN 0.95 AND 1.05, 1, 0)), 3) AS share_out_in_0_95_1_05,
       COUNTIF(event_after_first_in = 'out') AS next_event_is_outflow
FROM w
