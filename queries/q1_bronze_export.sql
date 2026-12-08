-- Q1. Bronze export: all value-bearing ETH transfers and whitelisted token transfers for one month.
-- Store:  BigQuery (bigquery-public-data.crypto_ethereum) -> GCS Parquet
--         gs://ftm-aml-2ca76245/bronze/eth_value_edges/month=YYYY-MM/part-*.parquet
-- Run by: src/bronze/export_bigquery.py (renders {START} {END}; one job per month, dry-run first,
--         maximum_bytes_billed = 100 GB; logged in data/bq_cost_log.csv)
-- How:    the SELECT below runs as a query job into `aml.bronze_edges_<yyyy_mm>` (pruned scan, ~60 GB/month),
--         then a free BigQuery extract job writes that table to GCS as SNAPPY Parquet.
--         Reason: EXPORT DATA directly over the public views was rejected by the byte cap on 2026-12-08:
--         "Query exceeded limit for bytes billed: 100000000000. 5441535868928 or higher required."
--         BigQuery checks EXPORT DATA against the unpruned view size (5.4 TB); the plain SELECT dry-runs at
--         60.69 GB for January. Nothing was billed for the rejected job.
-- Filters (same as src/batch/sql/common_edges.sql, the November ask-it-twice edge definition):
--   traces: status = 1, value > 0, plain calls (call_type 'call' or NULL), create, suicide;
--           delegatecall / staticcall / callcode are excluded because they move no value of their own
--   token_transfers: 8 whitelisted assets only (F6: spam tokens forge Transfer events), value > 0
--   both: from and to not NULL
-- Values stay raw (wei / token base units) as STRING. Silver normalises them.
-- Check:  rows in the staging table = rows Spark reads from the month folder
--         (docs/results/w1_batch.md); dry-run bytes vs billed bytes in data/bq_cost_log.csv;
--         the Feb 21 - Mar 10 subset reproduces the 7,161 ask-it-twice count in Spark (Q3).
-- Cost:   see docs/results/w1_batch.md (per-month dry-run and billed GB).
SELECT 'traces' AS source_table,
       transaction_hash AS tx_hash,
       block_timestamp,
       block_number,
       from_address,
       to_address,
       'ETH' AS asset,
       CAST(value AS STRING) AS value_raw,
       trace_address,
       CAST(NULL AS INT64) AS log_index,
       trace_type,
       call_type
FROM `bigquery-public-data.crypto_ethereum.traces`
WHERE block_timestamp >= TIMESTAMP '{START}' AND block_timestamp < TIMESTAMP '{END}'
  AND status = 1 AND value > 0
  AND ((trace_type = 'call' AND IFNULL(call_type, 'call') = 'call') OR trace_type IN ('create', 'suicide'))
  AND from_address IS NOT NULL AND to_address IS NOT NULL
UNION ALL
SELECT 'token_transfers',
       transaction_hash,
       block_timestamp,
       block_number,
       from_address,
       to_address,
       token_address,
       value,
       CAST(NULL AS STRING),
       log_index,
       CAST(NULL AS STRING),
       CAST(NULL AS STRING)
FROM `bigquery-public-data.crypto_ethereum.token_transfers`
WHERE block_timestamp >= TIMESTAMP '{START}' AND block_timestamp < TIMESTAMP '{END}'
  AND token_address IN (
    '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2',  -- WETH
    '0xdac17f958d2ee523a2206206994597c13d831ec7',  -- USDT
    '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48',  -- USDC
    '0x6b175474e89094c44da98b954eedeac495271d0f',  -- DAI
    '0xae7ab96520de3a18e5e111b5eaab095312d7fe84',  -- stETH
    '0x7f39c581f595b53c5cb19bd0b3f8da6c935e2ca0',  -- wstETH
    '0xd5f7838f5c461feff7fe49ea5ebaf7728bb0adfa',  -- mETH
    '0xe6829d9a7ee3040e1276fa75293bde931859e8fa')  -- cmETH
  AND SAFE_CAST(value AS BIGNUMERIC) > 0
  AND from_address IS NOT NULL AND to_address IS NOT NULL;

-- Contracts (one job, all history; is_contract tag for silver/addresses; matches the November
-- contract_flags.sql, which also used the whole table). Same query-then-extract path, to bronze/contracts/:
-- SELECT address, MIN(block_timestamp) AS created_ts, LOGICAL_OR(is_erc20) AS is_erc20
-- FROM `bigquery-public-data.crypto_ethereum.contracts` GROUP BY address;
