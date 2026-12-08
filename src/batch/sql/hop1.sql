-- Hop 1: every value edge sent BY a seed wallet inside the window.
-- grain: one row per transfer (tx_hash, from, to, asset, amount); a tx can carry several transfers.
CREATE OR REPLACE TABLE `{PROJECT}.aml.hop1_edges` AS
{EDGES}
SELECT e.*, 1 AS hop, s.source AS seed_source, s.category AS seed_category, s.is_bybit_seed
FROM edges e
JOIN `{PROJECT}.aml.seeds` s ON e.from_address = s.address
WHERE e.to_address != '0x0000000000000000000000000000000000000000';
