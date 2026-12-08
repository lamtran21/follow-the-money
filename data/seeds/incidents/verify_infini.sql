-- Verify Infini (2025-02-24) Ethereum candidates from Rekt (2025-02-24) and Etherscan "Infini Exploiter" labels.
-- Question: did USDC leave the Infini contract 0x9a79f4105a4e1a050ba0b42f25351d394fa7e1dc to the attacker,
--   and did ETH move on to the fresh address, on 2025-02-23..25 UTC?
-- Store: bigquery-public-data.crypto_ethereum (traces for native ETH, token_transfers for tokens).
-- Check: expect ~49.5M USDC out of 0x9a79 and ~17.7k ETH into 0xfcc8 (Rekt).
-- Cost: dry-run first, cap 10 GB.
WITH cand AS (
  SELECT a FROM UNNEST([
    '0xc49b5e5b9da66b9126c1a62e9761e6b2147de3e1',
    '0xfcc8ad911976d752890f2140d9f4edd2c64a6e49',
    '0x3ac96134fb0e42a52d33045aee50b89790f05ed0',
    '0x9a79f4105a4e1a050ba0b42f25351d394fa7e1dc']) a
), eth AS (
  SELECT 'ETH' AS asset, from_address, to_address, COUNT(*) n, SUM(value)/1e18 AS amount,
         MIN(block_timestamp) first_ts, MAX(block_timestamp) last_ts
  FROM `bigquery-public-data.crypto_ethereum.traces`
  WHERE block_timestamp >= '2025-02-23' AND block_timestamp < '2025-02-26'
    AND (to_address IN (SELECT a FROM cand) OR from_address IN (SELECT a FROM cand))
    AND status = 1 AND value > 0
  GROUP BY from_address, to_address
), tok AS (
  SELECT token_address AS asset, from_address, to_address, COUNT(*) n,
         CAST(SUM(SAFE_CAST(value AS BIGNUMERIC)) AS FLOAT64) AS amount,
         MIN(block_timestamp) first_ts, MAX(block_timestamp) last_ts
  FROM `bigquery-public-data.crypto_ethereum.token_transfers`
  WHERE block_timestamp >= '2025-02-23' AND block_timestamp < '2025-02-26'
    AND token_address IN ('0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48','0x6b175474e89094c44da98b954eedeac495271d0f',
                          '0xdac17f958d2ee523a2206206994597c13d831ec7','0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2')
    AND (to_address IN (SELECT a FROM cand) OR from_address IN (SELECT a FROM cand))
  GROUP BY token_address, from_address, to_address
)
SELECT * FROM eth UNION ALL SELECT * FROM tok
ORDER BY first_ts
