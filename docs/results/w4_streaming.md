# W4 Streaming results (2026-12-08, laptop, Docker)

Live Ethereum mainnet → Redpanda → Spark Structured Streaming (Docker, `apache/spark:3.5.3-python3`, `local[*]`) → MongoDB `aml.alerts` (container `ftm-atlas`) + Parquet bronze/gold. Every number below comes from the logs and files listed with it. No cloud resources were created.

## Headline numbers

| Test | Result |
|---|---|
| Live run, real mainnet | 25.0 min, 123 contiguous blocks (26,587,965–26,588,087), 38,941 edges (14,222 ETH + 24,719 token), 0 Kafka errors, 0 reorgs |
| Live completeness | Kafka messages 38,941 = archive rows 38,941 = distinct `edge_id` 38,941 = listener count 38,941 |
| Live head lag (block timestamp → listener fetch) | mean 3.31 s, max 15.48 s; 4.91 blocks/min, 1,537 edges/min |
| Live alerts (final rules) | 71: GRAPH_HIT 64, PASS_THROUGH 7, LIST_HIT 0, on 9 addresses |
| Live latency, Kafka ingest → MongoDB write (alerts) | p50 2.66 s, p95 9.44 s, max 20.17 s (n = 71) |
| Live latency, block timestamp → MongoDB write (alerts) | p50 6.44 s, p95 17.40 s, max 22.69 s |
| Live latency, Kafka ingest → archive write (120 micro-batches, all 38,941 edges) | batch p50 7.94 s, p95 17.40 s |
| Unpaced replay Bybit Feb 21–28 | 11,248 edges produced in 0.68 s (16,432 rows/s); first Kafka ingest → last MongoDB write 26.5 s |
| Stream ask-it-twice | MongoDB (MQL) 15,036 = Parquet archive (DuckDB) 15,036 = batch recomputation (DuckDB) 15,036. Key-level set differences 0 in all directions |
| Q8 pass-through, replay vs batch | stream 2,000 alerts on 1,013 wallets = DuckDB batch join 2,000 on 1,013 wallets. Set differences 0 |

## 1. Live listener (`src/streaming/live_listener.py`)

Changes:
* Per block, 2 HTTP calls: `eth_getBlockByHash(full)` for native ETH (top-level txs with value > 0) and `eth_getLogs({blockHash, address: 8 tokens, topics: [Transfer]})` for WETH, USDT, USDC, DAI, stETH, wstETH, mETH, cmETH. Decimals were checked with `eth_call decimals()` on mainnet. Zero-value transfers are dropped.
* `edge_id` per memo Section 4: ETH `tx_hash + ':'` (root call, empty trace_address), token `tx_hash + ':log' + log_index`. Every message carries `block_hash`. Kafka key = `tx_hash`.
* Reorgs: ring buffer of 64 (height → hash, edge count). A parent mismatch walks back by number, refetches canonical blocks and republishes them, and counts orphaned edges. A height gap is backfilled. Duplicate heads are skipped. Tested offline on a fabricated chain: a depth-2 reorg republished 2 blocks and counted 4 orphaned edges; a 2-block gap was backfilled; a duplicate head was skipped.
* HEALTH log line and JSON-lines file every 60 s: blocks/min, edges/min, head lag mean/max, fetch time, RPC errors, reorgs, backfills, Kafka errors, reconnects.
* Known limit: internal ETH transfers need traces (`trace_block` / `debug_traceBlockByHash`). The Alchemy free tier and public nodes do not serve them. Live native ETH is top-level only. Batch bronze (BigQuery traces) has internal transfers.

Live run against `wss://ethereum-rpc.publicnode.com` / `https://ethereum-rpc.publicnode.com` (no key, 2 requests per block):

```
ETH_WS_URL=wss://ethereum-rpc.publicnode.com ETH_HTTP_URL=https://ethereum-rpc.publicnode.com \
  python src/streaming/live_listener.py --run-minutes 25 --metrics-file data/stream/live_metrics.jsonl
```

| Metric | Value |
|---|---|
| Duration | 25.02 min (2026-12-08 20:50:06–21:15:05 UTC) |
| Blocks | 123 (120 from heads, 3 backfilled), contiguous, 123 distinct block hashes |
| Edges | 38,941: ETH 14,222, USDT 11,072, USDC 9,520, WETH 3,674, DAI 383, wstETH 48, stETH 21, mETH 1 |
| RPC errors | 13, all retried. Most were `eth_getLogs` "block not found" right after a head (the load-balanced public node lags by about a second) |
| Failed heads | 3 heads returned an empty block; the next head backfilled them. The retry loop added after the run (4 tries, 1–4 s back-off on empty blocks) handles this case directly |
| Reorgs | 0 in 25 min |

Files: `data/stream/live_listener_run1.log`, `data/stream/live_metrics.jsonl`, `data/stream/live_summary.json`.

## 2. Spark job (`src/streaming/spark_score_stream.py`)

* Reads `eth.transfers` (source `live`) and `eth.transfers.replay` (source `replay`). Each topic runs its own three queries with its own watermark (live 10 min, replay 2 h). This keeps 2025 replay event times apart from 2026 live event times.
* Query `archive_<source>`: every Kafka message (raw JSON, topic, partition, offset, kafka_ts, parsed fields) to `<out>/bronze/stream_archive/source=/dt=/`, then one `aml.stream_metrics` document per micro-batch with ingest → write percentiles.
* Query `alerts_<source>`: explode each edge into from/to keys, one broadcast equi-join to the targets table. LIST_HIT = address on `data/seeds/seeds.csv` (2,705 addresses) and `event_time >= list_date`. GRAPH_HIT = watchlist `hop >= 1` and `is_contract = false` (7,544 addresses).
* Query `passthrough_<source>` (Q8): stream-stream inner join with watermarks on both sides. Inflow from a non-contract watchlist or listed wallet to W outside S and outside known contracts (10,461 blocked addresses); outflow from W, same asset, other tx, within 60 min, 95–105% of the inflow.
* Sink (foreachBatch): MongoDB upsert on `_id = tx_hash:address:alert_type`, `$setOnInsert` for `written_at, latency_s, ingest_to_write_s`. Then Parquet `<out>/gold/alerts/source=/q=/batch=<id>/` in overwrite mode, so a retried batch replaces its own files.
* Document fields follow memo Section 4: `alert_type, source, event_time, latency_s`, embedded `watchlist {address, risk_score, hop, category, seed_source, ppr, watchlist_version}`, plus `labels`, `passthrough`, `writer = "w4_spark_score_stream"`.
* MongoDB index created by W4: unique `uniq_tx_address_type` on (tx_hash, address, alert_type). W5 created `event_time`, `type_time`, `address` and the TTL `ttl_written_at_14d` on `written_at`.
* Paths take local or `gs://` (`--out`, `--checkpoints`). Watchlist path is an argument (`--watchlist`, default `data/parquet/watchlist.parquet`; W1's `gs://…/gold/watchlist/` later).

Command (local):

```
cd src/streaming
MSYS_NO_PATHCONV=1 docker compose --profile spark run --rm --name spark-stream spark \
  --out data/stream/v2 --watchlist data/parquet/watchlist.parquet \
  --labels data/seeds/seeds.csv --contracts data/parquet/contract_flags.parquet
```

## 3. Live alerts (test a)

The live run used the first version of the job, which also alerted on watchlist contracts. It wrote 1,042 alerts: GRAPH_HIT 831, PASS_THROUGH 211, LIST_HIT 0. Of these, 767 GRAPH_HIT and 209 PASS_THROUGH involved 56 watchlist rows flagged `is_contract` (CoW settlement `0x9008…ab41`, LI.FI diamond `0x1231…4eae`, a DEX pool `0xe055…939f`). The job now excludes watchlist contracts from GRAPH_HIT and from pass-through sources (memo rule: contracts stay terminal). The 976 contract alerts were deleted from MongoDB, leaving 71. The live Parquet under `data/stream/v2/gold/alerts/source=live/` still holds the 1,042 first-version rows.

| | Count |
|---|---|
| LIST_HIT | 0 (no listed address transacted in these 123 blocks) |
| GRAPH_HIT | 64: 63 on `0xf89d…aa40` (hop 1 from an OFAC seed, risk 0.92), 1 on `0x6312…72dd` (hop 2, derived) |
| PASS_THROUGH | 7: wallets that received 0.007–0.27 ETH from `0xf89d…aa40` and forwarded 99.91–99.99% within 84–168 s |

`0xf89d…aa40` sent many small ETH payments in 25 minutes and its receivers swept them out within 3 minutes. This pattern matches an exchange or payout hot wallet and its deposit addresses. These 71 alerts are probably false positives from one hub-like hop-1 wallet. A hub cap on the watchlist (W1) would remove them.

Latency (MongoDB `aml.alerts`, `summarize_stream.py --source live --until 2026-12-08T21:16`):

| Measure | p50 | p95 | p99 | max | n |
|---|---|---|---|---|---|
| Kafka ingest → MongoDB write, 71 final alerts | 2.66 s | 9.44 s | 14.94 s | 20.17 s | 71 |
| Kafka ingest → MongoDB write, all 1,042 first-version alerts | 2.90 s | 10.56 s | 20.17 s | 23.68 s | 1,042 |
| Block timestamp → MongoDB write, 71 alerts | 6.44 s | 17.40 s | 20.62 s | 22.69 s | 71 |
| Kafka ingest → archive commit, per micro-batch p50 | 7.94 s | 17.40 s | 21.03 s | 21.60 s | 120 batches |

The MongoDB bulk upsert itself took 8–70 ms per batch. Most of the latency is micro-batch scheduling: 6 queries share one local Spark driver, the trigger is 2 s, and each archive batch commits partitioned Parquet to a Windows bind mount. The first 3 batches (Spark warm-up) took 11–16 s.

## 4. Unpaced replay and the stream ask-it-twice (test b)

```
python src/streaming/replay_producer.py data/parquet/edges_raw.parquet --start 2025-02-21 --end 2025-03-01 --speedup 0
python src/streaming/check_replay.py --out data/stream/v2 --json data/stream/replay_check.json
```

* Producer: 11,248 edges (`edges_raw.parquet`, block_timestamp in [2025-02-21, 2025-03-01) UTC) in 0.68 s, 16,432 rows/s, 0 delivery errors. Replay `edge_id` = `tx_hash:r<n>` (the file has no trace or log ids).
* Spark: 2 micro-batches. First Kafka ingest 21:17:09.69 UTC, last MongoDB write 21:17:36.19 UTC = 26.5 s end to end, about 424 edges/s including both alert writes. Archive rows 11,248 = distinct edge_id 11,248.
* Throughput per query from the Q8 job's Spark progress (same 11,248 edges, 1 batch): archive 1,084 rows/s, alerts 2,383 exploded rows/s (22,496 rows = 2 per edge), pass-through 1,298 rows/s (22,496 rows from 2 Kafka reads). These are small-input numbers dominated by fixed batch cost. F22 measured 13.5k edges/s on a 200k-row backlog.

Ask-it-twice (same keys, `data/stream/replay_check.json`):

| Method | LIST_HIT | GRAPH_HIT | PASS_THROUGH | Total |
|---|---|---|---|---|
| MongoDB MQL (`source: "replay", writer: "w4_spark_score_stream"`) | 1,515 | 13,521 | 0 | **15,036** |
| Parquet archive, DuckDB distinct keys | 1,515 | 13,521 | 0 | **15,036** |
| Batch recomputation in DuckDB | 1,515 | 13,521 | 0 | **15,036** |

Key-level differences: expected − Parquet 0, Parquet − expected 0, expected − MongoDB 0, MongoDB − expected 0. Parquet holds 15,127 rows for 15,036 keys: 91 rows repeat a key (one tx with several edges touching the same address). MongoDB keeps one document per key.

PASS_THROUGH is 0 with the full watchlist: almost every receiver in these edges is itself on the watchlist, so no unlisted wallet exists to flag. Q8 below uses the day-0 view.

LIST_HIT uses effective dating: FBI addresses fire only from 2025-02-26, OFAC and ScamSniffer (list_date 2026-11-15, the pull date) never fire on 2025 replay events.

Before this run W5 had loaded batch alerts (`loaded_by: w5_batch_replay`, 842 at 20:51 UTC) into `aml.alerts` with the same `_id` rule. The replay upserts took over every W5 document with a matching `_id` (now `writer = w4_spark_score_stream`). 66 W5 GRAPH_HIT documents remain without `writer`. They are outside every count above.

## 5. Q8 pass-through, stream vs batch (test c)

```
MSYS_NO_PATHCONV=1 docker compose -f src/streaming/docker-compose.yml --profile spark run --rm --name spark-q8 spark \
  --sources replay --out data/stream/q8 --watchlist data/stream/q8/watchlist_hop0.parquet \
  --labels data/seeds/seeds.csv --contracts data/parquet/contract_flags.parquet --run-seconds 150
python queries/q8_stream_passthrough.py --out data/stream/q8
```

S = day-0 lists: watchlist hop 0 (71 seeds, `data/stream/q8/watchlist_hop0.parquet`) plus `seeds.csv`, 2,705 addresses. Same 11,248 replay edges.

| | Alerts | Wallets |
|---|---|---|
| Spark stream-stream join (Parquet `q=passthrough`) | 2,000 | 1,013 |
| DuckDB batch join (`check_replay.passthrough_sql`, 0.43 s) | 2,000 | 1,013 |
| Set difference, both directions | 0 | |

Median dwell 252 s, median out/in ratio 1.0000. MongoDB upserted 2,000 PASS_THROUGH documents (2,387 join rows, several inflows per outflow). Result: `queries/results/Q8.json`, batch alert list `queries/results/Q8_batch_alerts.csv`.

The replay arrived as one micro-batch, so watermark eviction was exercised only in the live run (211 first-version pass-through matches across 120 micro-batches).

## 6. Cloud scripts (written, not run)

| File | Content |
|---|---|
| `infra/vm/docker-compose.yml` | Redpanda (internal `redpanda:29092`, VPC listener `0.0.0.0:9092` advertised on `${INTERNAL_IP}:9092`), Console on 127.0.0.1:8080, listener, topics init, replay producer (profile `replay`). `restart: always` on broker, console, listener. The one-shot replay uses `on-failure` so a finished replay does not restart |
| `infra/vm/Dockerfile` | Python 3.11 image with the listener and producer. Built and smoke-tested locally (both scripts start; image removed after) |
| `infra/stream_up.sh` | Secret Manager (`ftm-eth-ws-url`, `ftm-eth-http-url`, `ftm-mongodb-uri-writer`), upload to `gs://ftm-aml-2ca76245/stream/`, firewall `ftm-kafka-internal` tcp:9092 from 10.128.0.0/9 and IAP SSH, VM `ftm-kafka` e2-standard-2 us-central1-a with startup script, Dataproc `ftm-stream` single-node n2-standard-2 image 2.2 `--max-idle=30m --max-age=96h` with pymongo, job submit `--max-failures-per-hour=3`, `spark.jars.packages=spark-sql-kafka-0-10_2.12:3.5.1`, `--out gs://ftm-aml-2ca76245`, checkpoints `gs://ftm-aml-2ca76245/checkpoints/stream_v1` |
| `infra/stream_down.sh` | Kills active jobs, deletes `ftm-stream`, stops `ftm-kafka` (`DELETE_VM=1` deletes it) |
| `infra/replay_bybit.sh` | Paced replay of 2025-02-21 at 60× (about 24 min) with `--rebase-to-now` on the VM over IAP. `RESET=1` first deletes earlier W4 replay alerts so the demo shows them arriving. `LOCAL=1` targets the laptop |

All use account llamatrn212@gmail.com and project `project-2ca76245-f5c5-4ca6-924`. `bash -n` passes on all three scripts, and `docker compose config` passes on the VM compose file.

Cost estimate per hour (in `stream_up.sh`): VM $0.067 + disk $0.004 + Dataproc single node $0.097 + Dataproc fee $0.020 + disk $0.006 + GCS < $0.01 = about $0.20/h, $4.80/day. Reusing `ftm-spark` (`STREAM_CLUSTER=ftm-spark`) leaves about $0.07/h. vCPU: ftm-spark 12 + ftm-kafka 2 + ftm-stream 2 = 16 of 16.

## 7. Notes for other agents

* W5: alerts carry `writer`, `source`, `written_at`. Filter `{writer: "w4_spark_score_stream"}` for stream output. One extra collection, `aml.stream_metrics` (one doc per archive micro-batch, no indexes), holds the ingest → write latency for every live edge.
* W1: the stream reads any watchlist Parquet with `address, risk_score, hop, seed_category|category, seed_source, ppr, is_contract`. Pass `--watchlist gs://…/gold/watchlist/`. A hub cap in the watchlist would remove the `0xf89d…aa40` live false positives.
* W1/silver: live `edge_id` for top-level ETH is `tx_hash:` (empty root trace_address). Please use the same rule for root traces in silver so live and batch ids line up.
* W6: `alert_id` = `tx_hash:address:alert_type` is the `_id` for `aml.explanations`.

## 8. Files

* Code: `src/streaming/{live_listener,replay_producer,spark_score_stream,check_replay,summarize_stream,edge_schema}.py`, `src/streaming/docker-compose.yml`, `src/streaming/README.md`, `queries/q8_stream_passthrough.py`
* Cloud: `infra/vm/docker-compose.yml`, `infra/vm/Dockerfile`, `infra/stream_up.sh`, `infra/stream_down.sh`, `infra/replay_bybit.sh`
* Evidence: `data/stream/live_listener_run1.log`, `data/stream/live_metrics.jsonl`, `data/stream/live_summary.json`, `data/stream/spark_v2_run1.log` (live), `data/stream/spark_v2_run2.log` (replay), `data/stream/spark_q8_run.log`, `data/stream/replay_unpaced_producer.log`, `data/stream/replay_check.json`, `queries/results/Q8.json`, `queries/results/Q8_batch_alerts.csv`
* Data: `data/stream/v2/{bronze/stream_archive,gold/alerts,checkpoints}`, `data/stream/q8/`

Containers left running: `ftm-atlas` (W5), `ftm-neo4j` (W3), `redpanda` and `redpanda-console` (topics hold the live and replay messages). The Spark containers are stopped.
