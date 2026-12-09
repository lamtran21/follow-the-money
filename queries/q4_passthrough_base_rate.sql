-- Q4. How rare is the pass-through signature in normal traffic?
-- Question: share of all EOAs active in Q1 2025 (>= 1 ETH-eq received) that forward 95-105% of what they
--           received with a first outflow within 30 minutes of their first inflow, compared with the
--           Bybit hop-1 EOAs (prod run, same definition). Lift = tainted share / population share.
-- Store:    Spark SQL on Dataproc over gs://ftm-aml-2ca76245/silver/{transfers,addresses} and
--           gold/hop_nodes/run=prod. Run by src/gold/gold_features.py --population (statement 1 creates
--           the view q4_wallets, statement 2 returns the summary). Dust rows (< 1e-9 ETH-eq) excluded.
-- Check:    10 random pass-through wallets from q4_wallets are recomputed from raw silver rows with the
--           DataFrame API in the same job (gold/q4_spotcheck); both must agree.
-- Result:   queries/results/Q4.csv; runtime in docs/results/w1_batch.md.
CREATE OR REPLACE TEMP VIEW q4_wallets AS
WITH t AS (SELECT `from` AS src, `to` AS dst, ts, eth_eq FROM silver_transfers WHERE NOT is_dust),
eoa AS (SELECT address FROM silver_addresses WHERE NOT is_contract AND in_deg > 0),
fin AS (SELECT dst AS address, MIN(ts) AS first_in_ts, SUM(eth_eq) AS eth_in FROM t GROUP BY dst),
fout AS (SELECT t.src AS address, MIN(t.ts) AS first_out_ts, SUM(t.eth_eq) AS eth_out
         FROM t JOIN fin ON t.src = fin.address AND t.ts >= fin.first_in_ts GROUP BY t.src)
SELECT f.address, f.first_in_ts, o.first_out_ts, f.eth_in, COALESCE(o.eth_out, 0) AS eth_out,
       CAST(unix_timestamp(o.first_out_ts) - unix_timestamp(f.first_in_ts) AS DOUBLE) / 60.0 AS dwell_min,
       COALESCE(o.eth_out, 0) / f.eth_in AS out_in,
       COALESCE((unix_timestamp(o.first_out_ts) - unix_timestamp(f.first_in_ts)) / 60.0 <= 30
                AND COALESCE(o.eth_out, 0) / f.eth_in BETWEEN 0.95 AND 1.05, FALSE) AS pass_through
FROM fin f JOIN eoa e ON f.address = e.address LEFT JOIN fout o ON f.address = o.address
WHERE f.eth_in >= 1;

WITH tainted AS (
  SELECT DISTINCT address FROM gold_hop_nodes
  WHERE incident_id = 'bybit_2025_02_21' AND hop_min = 1 AND NOT is_contract AND NOT is_seed)
SELECT 'population_q1_eoa_ge1eth' AS cohort, COUNT(*) AS n_wallets,
       SUM(CAST(pass_through AS INT)) AS n_pass_through, AVG(CAST(pass_through AS INT)) AS share_pass_through,
       percentile_approx(dwell_min, 0.5) AS median_dwell_min,
       AVG(CAST(out_in BETWEEN 0.95 AND 1.05 AS INT)) AS share_outin_95_105
FROM q4_wallets
UNION ALL
SELECT 'bybit_hop1_eoa_ge1eth', COUNT(*), SUM(CAST(w.pass_through AS INT)), AVG(CAST(w.pass_through AS INT)),
       percentile_approx(w.dwell_min, 0.5), AVG(CAST(w.out_in BETWEEN 0.95 AND 1.05 AS INT))
FROM q4_wallets w JOIN tainted USING (address);
