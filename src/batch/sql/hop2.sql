-- Hop 2: value edges sent BY hop-1 wallets, time-respecting and hub-pruned.
--  * time-respecting: edge time >= the hop-1 wallet's first tainted inflow
--  * hub-pruned: hop-1 wallets with > {HUB_DEG} distinct receivers in the window are
--    kept as terminal nodes (exchanges, routers, bridges) and not expanded
--  * seeds are not re-expanded as hop-1 wallets (they are already hop 0)
CREATE OR REPLACE TABLE `{PROJECT}.aml.hop1_nodes` AS
SELECT to_address AS address,
       MIN(block_timestamp) AS first_tainted_ts,
       LOGICAL_OR(is_bybit_seed) AS from_bybit,
       ARRAY_AGG(DISTINCT seed_category) AS seed_categories,
       COUNT(*) AS n_in_edges,
       SUM(IF(asset_symbol IN ('ETH','WETH','stETH','wstETH','mETH','cmETH'), amount, 0)) AS eth_eq_in,
       SUM(IF(asset_symbol IN ('USDT','USDC','DAI'), amount, 0)) AS usd_stable_in
FROM `{PROJECT}.aml.hop1_edges`
WHERE to_address NOT IN (SELECT address FROM `{PROJECT}.aml.seeds`)
GROUP BY to_address;

CREATE OR REPLACE TABLE `{PROJECT}.aml.hop2_edges` AS
{EDGES},
cand AS (
  SELECT e.*, n.first_tainted_ts, n.from_bybit
  FROM edges e JOIN `{PROJECT}.aml.hop1_nodes` n ON e.from_address = n.address
),
deg AS (
  SELECT from_address, COUNT(DISTINCT to_address) AS out_deg_window
  FROM cand GROUP BY from_address
)
SELECT c.tx_hash, c.block_timestamp, c.block_number, c.from_address, c.to_address,
       c.asset, c.asset_symbol, c.amount, c.source_table, 2 AS hop, c.from_bybit, d.out_deg_window
FROM cand c JOIN deg d USING (from_address)
WHERE d.out_deg_window <= {HUB_DEG}
  AND c.block_timestamp >= c.first_tainted_ts
  AND c.to_address != '0x0000000000000000000000000000000000000000';

-- hub list (hop-1 wallets not expanded), for EDA and labelling
CREATE OR REPLACE TABLE `{PROJECT}.aml.hop1_hubs` AS
{EDGES}
SELECT e.from_address AS address, COUNT(DISTINCT e.to_address) AS out_deg_window, COUNT(*) AS n_out_edges
FROM edges e JOIN `{PROJECT}.aml.hop1_nodes` n ON e.from_address = n.address
GROUP BY e.from_address
HAVING COUNT(DISTINCT e.to_address) > {HUB_DEG};
