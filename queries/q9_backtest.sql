-- Q9. Backtests A (Bybit) and B (Phemex): does graph expansion find the laundering wallets before the list?
-- Store:    DuckDB over the gold Parquet downloaded to data/gold/ (from gs://ftm-aml-2ca76245/gold/).
-- Run:      duckdb -c ".read queries/q9_backtest.sql"   (from the project root)
-- Backtest A: seed only the Bybit exploiter 0x47666fab8bd0ac7003bce3f5c3585383f09486e2 from 2025-02-21 14:16:11 UTC
--           (gold_hops --run backtest_a, hops 1-3, hub > 500 / contracts / other labels terminal).
--           Held-out positives: the 51 FBI IC3 PSA I-022625 addresses, published 2025-02-26. The PSA time of
--           day is not in our sources, so lead time is measured to 2025-02-26 00:00 UTC (a lower bound).
--           Recall at hop 1/2/3 (all reached; and reached before the PSA), median lead time, precision@51/100/500
--           over non-seed wallets ranked by risk_score then taint_eth_eq, analyst queue (risk >= 0.9 flagged
--           before the PSA) against the naive no-pruning rule (gold_hops --run naive_a).
-- Backtest B: seed only the Phemex exploiter 0x5b34414e95a8b8d0b16a39baf5b97cec1d517e22 from 2025-01-23 00:00 UTC,
--           frozen Bybit settings. Held-out positives: the 4 other verified Phemex wallets (W2,
--           data/seeds/incidents/phemex.csv, published 2025-01-24).
-- Check:    hand-verify 5 FBI wallets' first-flag times against raw rows (docs/results/w1_batch.md).
-- Cost:     DuckDB on the laptop, < 5 s. Results: queries/results/Q9_backtest_{a,b}.csv, Q9_queue_a.csv.
SET TimeZone = 'UTC';
CREATE OR REPLACE VIEW labels AS SELECT * FROM 'data/gold/silver_labels.parquet';
CREATE OR REPLACE VIEW nodes AS SELECT * FROM read_parquet('data/gold/backtest/hop_nodes_*.parquet', filename = true);
CREATE OR REPLACE VIEW feats AS SELECT * FROM read_parquet('data/gold/backtest/wallet_features_*.parquet', filename = true);

CREATE OR REPLACE MACRO run_of(f) AS regexp_extract(f, '(?:hop_nodes|wallet_features)_(.*)\.parquet', 1);

CREATE OR REPLACE TABLE bt AS
SELECT * FROM (VALUES
  ('A', 'backtest_a', 'bybit_2025_02_21', TIMESTAMPTZ '2025-02-26 00:00:00+00'),
  ('B', 'backtest_b', 'phemex_2025_01_23', TIMESTAMPTZ '2025-01-24 00:00:00+00')) t(bt, run, incident_id, list_ts);

CREATE OR REPLACE TABLE pos AS
SELECT DISTINCT b.bt, l.address FROM bt b JOIN labels l ON l.incident_id = b.incident_id
WHERE (b.bt = 'A' AND l.source LIKE 'fbi_%') OR (b.bt = 'B' AND l.role = 'laundering');

CREATE OR REPLACE TABLE reach AS
SELECT b.bt, n.address, n.hop_min, n.first_tainted_ts, (p.address IS NOT NULL) AS is_pos,
       n.first_tainted_ts < b.list_ts AS before_list,
       date_diff('second', n.first_tainted_ts, b.list_ts) / 3600.0 AS lead_h
FROM nodes n JOIN bt b ON run_of(n.filename) = b.run
LEFT JOIN pos p ON p.bt = b.bt AND p.address = n.address
WHERE NOT n.is_seed;

CREATE OR REPLACE TABLE ranked AS
SELECT b.bt, f.address, f.risk_score, f.taint_eth_eq, f.hop_min, (p.address IS NOT NULL) AS is_pos,
       ROW_NUMBER() OVER (PARTITION BY b.bt ORDER BY f.risk_score DESC, f.taint_eth_eq DESC, f.address) AS rk
FROM feats f JOIN bt b ON run_of(f.filename) = b.run
LEFT JOIN pos p ON p.bt = b.bt AND p.address = f.address
WHERE NOT f.is_seed;

-- diagnostic second ranking: tainted ETH-eq received (no behaviour weight)
CREATE OR REPLACE TABLE ranked_taint AS
SELECT bt, address, is_pos, ROW_NUMBER() OVER (PARTITION BY bt ORDER BY taint_eth_eq DESC, address) AS rk FROM ranked;

CREATE OR REPLACE TABLE naive AS
SELECT b.bt, n.address, n.hop_min, n.first_tainted_ts < b.list_ts AS before_list
FROM read_parquet('data/gold/backtest/naive_hop_nodes_*.parquet', filename = true) n
JOIN bt b ON regexp_extract(n.filename, 'naive_hop_nodes_(.*)\.parquet', 1) = b.bt
WHERE NOT n.is_seed;

CREATE OR REPLACE TABLE summary_base AS
SELECT b.bt, b.incident_id,
  (SELECT COUNT(*) FROM pos WHERE pos.bt = b.bt) AS positives,
  (SELECT COUNT(*) FROM reach r WHERE r.bt = b.bt AND r.is_pos AND r.hop_min <= 1) AS found_hop1,
  (SELECT COUNT(*) FROM reach r WHERE r.bt = b.bt AND r.is_pos AND r.hop_min <= 2) AS found_hop2,
  (SELECT COUNT(*) FROM reach r WHERE r.bt = b.bt AND r.is_pos AND r.hop_min <= 3) AS found_hop3,
  (SELECT COUNT(*) FROM reach r WHERE r.bt = b.bt AND r.is_pos AND r.before_list) AS found_before_list,
  (SELECT ROUND(median(lead_h), 1) FROM reach r WHERE r.bt = b.bt AND r.is_pos AND r.before_list) AS median_lead_h,
  (SELECT COUNT(*) FROM reach r WHERE r.bt = b.bt) AS reached_total,
  (SELECT COUNT(*) FROM reach r WHERE r.bt = b.bt AND r.before_list) AS reached_before_list,
  (SELECT COUNT(*) FROM ranked k JOIN reach r USING (bt, address) WHERE k.bt = b.bt AND k.risk_score >= 0.9
     AND r.before_list) AS queue_risk_ge_0_9_before_list,
  (SELECT COUNT(*) FROM ranked k JOIN reach r USING (bt, address) WHERE k.bt = b.bt AND k.risk_score >= 0.9
     AND r.before_list AND k.is_pos) AS queue_hits_before_list,
  (SELECT COUNT(*) FROM naive n WHERE n.bt = b.bt AND n.before_list) AS naive_reached_before_list,
  (SELECT COUNT(*) FROM naive n WHERE n.bt = b.bt) AS naive_reached_total
FROM bt b;

CREATE OR REPLACE TABLE summary AS
SELECT s.*,
  ROUND(found_hop1 / positives, 3) AS recall_hop1,
  ROUND(found_hop2 / positives, 3) AS recall_hop2,
  ROUND(found_hop3 / positives, 3) AS recall_hop3,
  ROUND(found_before_list / positives, 3) AS recall_before_list,
  ROUND(median_lead_h / 24, 2) AS median_lead_days,
  (SELECT ROUND(AVG(is_pos::INT), 3) FROM ranked k WHERE k.bt = s.bt AND k.rk <= s.positives) AS precision_at_positives,
  (SELECT ROUND(AVG(is_pos::INT), 3) FROM ranked k WHERE k.bt = s.bt AND k.rk <= 51) AS precision_at_51,
  (SELECT ROUND(AVG(is_pos::INT), 3) FROM ranked k WHERE k.bt = s.bt AND k.rk <= 100) AS precision_at_100,
  (SELECT ROUND(AVG(is_pos::INT), 3) FROM ranked k WHERE k.bt = s.bt AND k.rk <= 500) AS precision_at_500,
  (SELECT ROUND(AVG(is_pos::INT), 3) FROM ranked_taint k WHERE k.bt = s.bt AND k.rk <= 51) AS precision_at_51_by_taint,
  (SELECT ROUND(AVG(is_pos::INT), 3) FROM ranked_taint k WHERE k.bt = s.bt AND k.rk <= 100) AS precision_at_100_by_taint,
  (SELECT ROUND(AVG(is_pos::INT), 3) FROM ranked_taint k WHERE k.bt = s.bt AND k.rk <= 500) AS precision_at_500_by_taint,
  ROUND(reached_before_list / NULLIF(naive_reached_before_list, 0), 3) AS pruned_over_naive_before_list,
  ROUND(naive_reached_before_list / NULLIF(queue_risk_ge_0_9_before_list, 0), 1) AS queue_reduction_factor
FROM summary_base s;

-- queue per day before the list: pruned risk >= 0.9 vs naive
CREATE OR REPLACE TABLE queue_daily AS
WITH p AS (SELECT r.bt, CAST(r.first_tainted_ts AS DATE) AS d, COUNT(*) AS pruned_risk_ge_0_9
           FROM reach r JOIN ranked k USING (bt, address) WHERE k.risk_score >= 0.9 GROUP BY 1, 2),
     n AS (SELECT x.bt, CAST(y.first_tainted_ts AS DATE) AS d, COUNT(*) AS naive_flagged
           FROM naive x JOIN read_parquet('data/gold/backtest/naive_hop_nodes_*.parquet', filename = true) y
             ON x.address = y.address AND regexp_extract(y.filename, 'naive_hop_nodes_(.*)\.parquet', 1) = x.bt
           GROUP BY 1, 2)
SELECT COALESCE(p.bt, n.bt) AS bt, COALESCE(p.d, n.d) AS day, COALESCE(pruned_risk_ge_0_9, 0) AS pruned_risk_ge_0_9,
       COALESCE(naive_flagged, 0) AS naive_flagged
FROM p FULL JOIN n ON p.bt = n.bt AND p.d = n.d ORDER BY 1, 2;

COPY (SELECT * FROM summary WHERE bt = 'A') TO 'queries/results/Q9_backtest_a.csv' (HEADER);
COPY (SELECT * FROM summary WHERE bt = 'B') TO 'queries/results/Q9_backtest_b.csv' (HEADER);
COPY (SELECT * FROM queue_daily) TO 'queries/results/Q9_queue_daily.csv' (HEADER);
-- 5 FBI wallets for the hand check: first flag time, hop, the edge that flagged them
COPY (SELECT r.address, r.hop_min, r.first_tainted_ts, ROUND(r.lead_h, 1) AS lead_h
      FROM reach r WHERE r.bt = 'A' AND r.is_pos ORDER BY r.address LIMIT 5)
  TO 'queries/results/Q9_handcheck_a.csv' (HEADER);
SELECT * FROM summary;
