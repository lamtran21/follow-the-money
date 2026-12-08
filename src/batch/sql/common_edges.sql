-- Shared definition of a "value edge" for the Bybit analysis window.
-- Included by the hop scripts via {EDGES} substitution in run_hops.py.
-- Native ETH: traces (top-level + internal), successful, value-bearing calls/creates/selfdestructs.
-- Tokens: whitelist only (see findings F6: spam tokens forge Transfer events).
WITH tokens AS (
  SELECT * FROM UNNEST([
    STRUCT('0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2' AS token, 'WETH' AS sym, 18 AS dec),
    ('0xdac17f958d2ee523a2206206994597c13d831ec7', 'USDT', 6),
    ('0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48', 'USDC', 6),
    ('0x6b175474e89094c44da98b954eedeac495271d0f', 'DAI', 18),
    ('0xae7ab96520de3a18e5e111b5eaab095312d7fe84', 'stETH', 18),
    ('0x7f39c581f595b53c5cb19bd0b3f8da6c935e2ca0', 'wstETH', 18),
    ('0xd5f7838f5c461feff7fe49ea5ebaf7728bb0adfa', 'mETH', 18),
    ('0xe6829d9a7ee3040e1276fa75293bde931859e8fa', 'cmETH', 18)
  ])
),
edges AS (
  SELECT transaction_hash AS tx_hash, block_timestamp, block_number,
         from_address, to_address, 'ETH' AS asset, 'ETH' AS asset_symbol,
         CAST(value / 1e18 AS FLOAT64) AS amount, 'traces' AS source_table
  FROM `bigquery-public-data.crypto_ethereum.traces`
  WHERE block_timestamp >= '{START}' AND block_timestamp < '{END}'
    AND status = 1 AND value > 0
    AND ((trace_type = 'call' AND IFNULL(call_type, 'call') = 'call') OR trace_type IN ('create', 'suicide'))
    AND from_address IS NOT NULL AND to_address IS NOT NULL
  UNION ALL
  SELECT t.transaction_hash, t.block_timestamp, t.block_number,
         t.from_address, t.to_address, t.token_address, k.sym,
         CAST(SAFE_CAST(t.value AS BIGNUMERIC) / POW(10, k.dec) AS FLOAT64), 'token_transfers'
  FROM `bigquery-public-data.crypto_ethereum.token_transfers` t
  JOIN tokens k ON t.token_address = k.token
  WHERE t.block_timestamp >= '{START}' AND t.block_timestamp < '{END}'
    AND SAFE_CAST(t.value AS BIGNUMERIC) > 0
)
