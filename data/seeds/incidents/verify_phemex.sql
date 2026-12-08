-- Verify Phemex (2025-01-23) Ethereum attacker candidates from public sources.
-- Question: which candidates received ETH or tokens from the Phemex hot wallet
--   0x50be13b54f3eebbe415d20250598d81280e56772, or from another candidate, on 2025-01-23..24 UTC?
-- Store: bigquery-public-data.crypto_ethereum (traces for native ETH, token_transfers for tokens).
-- Check: expect large inflows from the hot wallet to the exploiter starting ~11:49 UTC (Rekt, Blockscope).
-- Cost: dry-run first, cap 10 GB.
WITH cand AS (
  SELECT a FROM UNNEST([
    '0x5b34414e95a8b8d0b16a39baf5b97cec1d517e22',
    '0x140dea3b704d724ddff41597b35a10ce0189661f',
    '0x069987773b3dee7ac4affb9f06a4a90f9984ab10',
    '0x6c42f03d730b7643939fa1d00416cb2985ed9cf3',
    '0x17bcc630b1409637d42dfb278f8e2ea9fc862631']) a
), src AS (
  SELECT a FROM cand UNION ALL SELECT '0x50be13b54f3eebbe415d20250598d81280e56772'
), eth AS (
  SELECT 'ETH' AS asset, from_address, to_address, COUNT(*) n, SUM(value)/1e18 AS amount,
         MIN(block_timestamp) first_ts, MAX(block_timestamp) last_ts
  FROM `bigquery-public-data.crypto_ethereum.traces`
  WHERE block_timestamp >= '2025-01-23' AND block_timestamp < '2025-01-25'
    AND to_address IN (SELECT a FROM cand) AND from_address IN (SELECT a FROM src)
    AND status = 1 AND value > 0
  GROUP BY from_address, to_address
), tok AS (
  SELECT token_address AS asset, from_address, to_address, COUNT(*) n,
         CAST(SUM(SAFE_CAST(value AS BIGNUMERIC)) AS FLOAT64) AS amount,
         MIN(block_timestamp) first_ts, MAX(block_timestamp) last_ts
  FROM `bigquery-public-data.crypto_ethereum.token_transfers`
  WHERE block_timestamp >= '2025-01-23' AND block_timestamp < '2025-01-25'
    AND to_address IN (SELECT a FROM cand) AND from_address IN (SELECT a FROM src)
  GROUP BY token_address, from_address, to_address
)
SELECT * FROM eth UNION ALL SELECT * FROM tok
ORDER BY to_address, first_ts
