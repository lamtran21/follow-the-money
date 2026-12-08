-- Final hop subgraph (edges) with pruning applied:
--  hop 1 = all whitelisted value edges out of seeds
--  hop 2 = edges out of hop-1 wallets that are (a) not hubs (out-degree <= 500), (b) not contracts,
--          (c) after the wallet's first tainted inflow  [a and c enforced in hop2.sql, b here]
CREATE OR REPLACE TABLE `{PROJECT}.aml.subgraph_edges` AS
SELECT tx_hash, block_timestamp, block_number, from_address, to_address, asset, asset_symbol, amount,
       source_table, hop, is_bybit_seed AS bybit_lineage, seed_category
FROM `{PROJECT}.aml.hop1_edges`
UNION ALL
SELECT e.tx_hash, e.block_timestamp, e.block_number, e.from_address, e.to_address, e.asset, e.asset_symbol,
       e.amount, e.source_table, e.hop, e.from_bybit, NULL
FROM `{PROJECT}.aml.hop2_edges` e
JOIN `{PROJECT}.aml.contract_flags` c ON e.from_address = c.address
WHERE NOT c.is_contract;

-- Ask-it-twice key number, method 1 (BigQuery SQL):
-- distinct non-seed wallets within 2 hops of the Bybit seeds, Feb 21 - Mar 10 2025.
CREATE OR REPLACE TABLE `{PROJECT}.aml.key_number_bq` AS
WITH bybit AS (SELECT * FROM `{PROJECT}.aml.subgraph_edges` WHERE bybit_lineage),
lvl AS (
  SELECT to_address AS address, MIN(hop) AS hop FROM bybit
  WHERE to_address NOT IN (SELECT address FROM `{PROJECT}.aml.seeds` WHERE is_bybit_seed)
  GROUP BY to_address
)
SELECT COUNT(*) AS wallets_within_2_hops, COUNTIF(hop = 1) AS at_hop1, COUNTIF(hop = 2) AS at_hop2
FROM lvl
