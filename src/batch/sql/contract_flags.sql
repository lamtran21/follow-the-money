-- Tag every address in the hop subgraph as contract / EOA (externally owned account).
-- Contracts (DEX pools, routers, solvers, staking contracts) mix tainted funds with unrelated volume,
-- so they are terminal nodes: we record funds reaching them but do not expand through them.
CREATE OR REPLACE TABLE `{PROJECT}.aml.contract_flags` AS
WITH nodes AS (
  SELECT address FROM `{PROJECT}.aml.seeds`
  UNION DISTINCT SELECT to_address FROM `{PROJECT}.aml.hop1_edges`
  UNION DISTINCT SELECT to_address FROM `{PROJECT}.aml.hop2_edges`
)
SELECT n.address, c.address IS NOT NULL AS is_contract, IFNULL(c.is_erc20, FALSE) AS is_erc20
FROM nodes n
LEFT JOIN (SELECT DISTINCT address, is_erc20 FROM `bigquery-public-data.crypto_ethereum.contracts`
           WHERE address IN (SELECT address FROM nodes)) c
USING (address)
