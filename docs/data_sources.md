# Data sources

Six sources feed the pipeline. Five are batch (history and labels). One is a live stream. Values in `[[ ]]` are filled from runs, in the same keys as `slides/build/final_numbers.json`.

## Summary

| # | Source | Size | Dates | Main fields | Why it matters |
|---|---|---|---|---|---|
| 1 | BigQuery `bigquery-public-data.crypto_ethereum.traces` | Exported together with token transfers: 154,377,978 value edges in bronze (52.5M Jan, 50.1M Feb, 51.8M Mar 2025), 35.9 GB of Parquet; 200.7 GB billed for the three monthly exports | 2025-01-01 to 2025-04-01 | `from_address`, `to_address`, `value`, `block_timestamp`, `block_number`, `transaction_hash`, `trace_address`, `trace_type`, `call_type`, `status` | Holds every ETH movement, including transfers made by contracts. The Bybit theft (401,347 ETH) is an internal trace. |
| 2 | BigQuery `crypto_ethereum.token_transfers` | Included in the 154.4M bronze edges above (`source_table` tells them apart) | 2025-01-01 to 2025-04-01 | `token_address`, `from_address`, `to_address`, `value`, `transaction_hash`, `log_index`, `block_timestamp`, `block_number` | Stablecoin and staked-ETH flows. Kept for 8 assets: WETH, USDT, USDC, DAI, stETH, wstETH, mETH, cmETH. |
| 3 | BigQuery `crypto_ethereum.contracts` | 109,964,621 addresses, 5.8 GB of Parquet; 5.9 GB billed once | 2015 to 2025-04-01 | `address`, `block_timestamp` | Marks contracts. Contracts are terminal nodes in the hop walk (finding F9). |
| 4 | Label lists | FBI 51; OFAC 123 current, 215 ever listed; ScamSniffer 2,530; incident seeds 5 Phemex + 2 Infini (3 rejected); exits 56. `labels_all.csv`: 2,950 rows, 2,855 addresses | FBI PSA 2025-02-26; OFAC and ScamSniffer pulled 2026-11-15 and December 2026 | `address`, `source`, `category`, `incident_id`, `published_at`, `effective_from`, `effective_to`, `source_url` | Seeds for the expansion and the held-out answer key for the backtests. |
| 5 | Binance daily ETH close (`data-api.binance.vision`, ETHUSDT 1d klines) | 122 days x 6 symbols = 732 rows | 2025-01-01 to 2025-04-01, plus the last 30 days | `date`, `symbol`, `usd` | Converts token amounts to ETH-equivalent and USD. |
| 6 | Alchemy Ethereum mainnet (WebSocket `newHeads`, `eth_getBlockByNumber`, `eth_getLogs`) | About 7,200 blocks a day; about 1.26M transactions a day (F11) | Live since the cloud stream start; `[[uptime_h]]` hours by recording | block number, timestamp, tx hash, from, to, value, token `Transfer` logs | Scores new deposits within seconds of their block. |

Total bronze history: 154.4M transfers and 110.0M contract addresses, 41.7 GB of Parquet on GCS (`data/bronze_export_stats.csv`). BigQuery bytes billed in December: 213.4 GB as of 2026-12-08 (`data/bq_cost_log.csv`), inside the 1 TiB monthly free tier.

## Per source: access, rights and hard parts

### 1-3. Ethereum history in BigQuery
- **Access.** Public dataset, queried in place by project `project-2ca76245-f5c5-4ca6-924`. All calls go through `src/common/gcp.py`, with a dry run and `maximum_bytes_billed` on every query. One `EXPORT DATA ... FORMAT PARQUET` per month writes bronze to `gs://.../bronze/eth_value_edges/month=YYYY-MM/`.
- **Rights.** Google Cloud public datasets program. Free to query within the 1 TiB monthly free tier.
- **Hard parts.**
  - The tables are views. Metadata shows 0 rows and no partitions. Filtering on `block_timestamp` prunes partitions, as dry runs confirm (F1).
  - ETH and token flows sit in different tables with different keys. The `edge_id` key joins them: `transaction_hash + ':' + trace_address` for traces, `transaction_hash + ':log' + log_index` for tokens.
  - Contract-made transfers appear only in traces (F5).
  - Spam tokens emit fake `Transfer` events from any address. 64% of token transfers involve one of 48,385 tokens outside the whitelist (F6, F12).
  - Heavy tails: 579 addresses have 1,000 or more senders, and the USDT contract has 802k (F13).
- **Scan cost.** About 30 GB per 18-day pass (F2). The 90-day export billed 206.6 GB once: 60.2 + 61.8 + 78.7 GB for the three months and 5.9 GB for contracts. Every hop after that runs in Spark at no BigQuery cost.

### 4. Label lists
| List | Where | Count | Rights | Hard part |
|---|---|---|---|---|
| FBI IC3 PSA I-022625-PSA (Bybit / TraderTraitor) | https://www.ic3.gov/psa/2025/psa250226 | 51 ETH addresses | US government, public | Manual extraction; a point-in-time list. The exploiter itself is absent from it (F4). |
| OFAC SDN digital currency addresses | Parsed mirror https://github.com/0xB10C/ofac-sanctioned-digital-currency-addresses | 123 current ETH addresses, 215 ever listed (28 commits of mirror history) | US government data; mirror under MIT | Delistings change labels. Tornado Cash left the list on 2025-03-21, so labels carry effective dates. |
| ScamSniffer scam database | https://github.com/scamsniffer/scam-database | 2,530 (Nov 15) | GPL-3.0; used for labels only | Community-sourced and noisy. Updated daily, which helps live hits. |
| Incident seeds (Bybit exploiter, Phemex, Infini) | Victim post-mortems, Blockscope, Rekt and explorer labels, each with an on-chain check | 1 Bybit exploiter, 5 Phemex, 2 Infini; 3 rejected | Public reporting | Every address must pass an on-chain check of a large outflow from the victim at the reported time (`src/labels/verify_exploiter.sql`). |
| Exits (THORChain router, bridges, Tornado Cash, exchange hot wallets) | Public explorer labels, one source URL per row | 56: 21 exchange, 15 DEX, 12 bridge, 5 mixer, 3 router | Public explorer pages | Hand-built table; marked as explorer labels. |

### 5. Binance daily prices
- **Access.** `https://data-api.binance.vision/api/v3/klines?symbol=ETHUSDT&interval=1d`, no key (`src/bronze/pull_prices.py`).
- **Rights.** Binance public market data, subject to the Binance Terms of Use.
- **Hard parts.** One pair covers the needs: ETH, WETH and stETH use the ETHUSDT close; USDT, USDC and DAI are set to 1.0 USD. The assumption is stated in `docs/results/w2_labels.md`.

### 6. Alchemy live blocks
- **Access.** Free Ethereum mainnet app. The listener on VM `ftm-kafka` subscribes to `newHeads`, fetches each block, and calls `eth_getLogs` for the 8 whitelisted tokens. URLs come from `.env`.
- **Rights.** Alchemy free-tier terms.
- **Hard parts.**
  - Chain reorganizations: the listener keeps a ring buffer of recent block hashes and re-emits on a reorg.
  - Quota: about 0.7M compute units a day (estimate), checked on the dashboard after the first hour.
  - Idempotent ingestion: the Kafka message key is `tx_hash`, and the Atlas alert key is unique on `(tx_hash, address, alert_type)`.

## Why this is big data

- **Volume.** Three months of value-bearing transfers are 154.4M rows. The address-level window functions and the 3-hop join over them exceed a 16 GB laptop, so they run in Spark on Dataproc. The same jobs run on the full 2015-2025 history with more workers.
- **Velocity.** An unbounded stream of about 7,200 blocks a day runs through Kafka and Spark Structured Streaming, 24 hours a day.
