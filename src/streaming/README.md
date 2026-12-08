# Streaming: live Ethereum → Kafka (Redpanda) → Spark Structured Streaming → MongoDB + Parquet

```
live_listener.py  newHeads WS + eth_getBlockByHash + eth_getLogs(8 tokens) ─► Kafka eth.transfers ────────┐
replay_producer.py  Parquet edges (Bybit Feb 21-28)                         ─► Kafka eth.transfers.replay ─┤
                                                                                                         ▼
spark_score_stream.py   per topic (own watermark): archive │ LIST_HIT + GRAPH_HIT │ PASS_THROUGH (Q8)
   ├─► <out>/bronze/stream_archive/source=/dt=/   every Kafka message (Parquet)
   ├─► <out>/gold/alerts/source=/q=/batch=/       every alert (Parquet, batch dirs overwritten on retry)
   ├─► MongoDB aml.alerts                         upsert on _id = tx_hash:address:alert_type
   └─► MongoDB aml.stream_metrics                 one doc per archive micro-batch (ingest → write latency)
```

`<out>` is a local path (`data/stream/v2`) or `gs://<bucket>` on Dataproc.

| File | Purpose |
|---|---|
| `edge_schema.py` | Edge JSON contract (`tx_hash, block_timestamp, block_number, from_address, to_address, asset, asset_symbol, amount, source_table`, optional `edge_id, block_hash`) |
| `live_listener.py` | Live feed. 2 HTTP calls per block. Reorg rewind, gap backfill, HEALTH log and JSON-lines metrics |
| `replay_producer.py` | Parquet → Kafka in event-time order. `--start/--end`, `--speedup` (0 = unpaced), `--rebase-to-now`. Default topic `eth.transfers.replay` |
| `spark_score_stream.py` | The streaming job (6 queries for 2 topics) |
| `check_replay.py` | Stream ask-it-twice: MongoDB (MQL) vs Parquet archive (DuckDB) vs batch recomputation (DuckDB) |
| `summarize_stream.py` | Alert counts and latency percentiles from MongoDB + listener metrics |
| `../../queries/q8_stream_passthrough.py` | Q8 check: stream pass-through alerts vs the same join in DuckDB |
| `docker-compose.yml` | Local Redpanda (`localhost:19092`), Console (`localhost:8080`), topics, `spark` service |
| `make_synthetic.py`, `summarize_alerts.py` | Synthetic data and the older F22 summary (kept for F22 reproducibility) |

## Alert rules

| alert_type | Fires when | Watchlist snapshot embedded |
|---|---|---|
| `LIST_HIT` | `from` or `to` is on a label list (`data/seeds/seeds.csv`: FBI, OFAC, ScamSniffer, incident seeds) and `event_time >= list_date` (earliest date over sources) | the address's watchlist row if any, plus `labels {sources, categories, list_date}` |
| `GRAPH_HIT` | `from` or `to` is on the graph watchlist with `hop >= 1` and `is_contract = false` | the address's watchlist row |
| `PASS_THROUGH` (Q8) | unlisted, non-contract wallet W receives asset A from a non-contract watchlist or listed wallet, then sends 95–105% of that amount of A in another tx within 60 min. Key = (out tx, W) | the source wallet's row, plus `passthrough {in_tx_hash, in_edge_id, out_edge_id, source_wallet, in_amount, ratio, dwell_s}` |

Every alert document has: `_id = alert_id`, `tx_hash, edge_id, address, alert_type, source (live|replay), event_time, block_number, matched_side, counterparty, asset, asset_symbol, amount, kafka_ts, processing_time, written_at, latency_s (written_at − event_time), ingest_to_write_s (written_at − kafka_ts), writer = "w4_spark_score_stream"`. The job creates one index: unique `(tx_hash, address, alert_type)`. W5 owns every other index. A TTL index belongs on `written_at` (replay `event_time` values are from 2025).

`edge_id` (memo Section 4): live ETH `tx_hash:` (root call, empty trace_address), live token `tx_hash:log<idx>`, replay rows without ids `tx_hash:r<n>`.

## Live feed limits

* Native ETH comes from top-level transactions only. Internal ETH transfers (contract calls that move ETH) need `trace_block` or `debug_traceBlockByHash`. The Alchemy free tier and public nodes do not serve them. Batch bronze (BigQuery traces) has them.
* Tokens: the 8 whitelisted contracts (WETH, USDT, USDC, DAI, stETH, wstETH, mETH, cmETH; findings F6), all `Transfer` logs, zero values dropped.
* Reorgs: orphaned edges stay in Kafka and the archive with their `block_hash`. Silver drops non-canonical block hashes.
* Without an Alchemy key, the keyless public node works: `wss://ethereum-rpc.publicnode.com` and `https://ethereum-rpc.publicnode.com`.

## Local run (tested 2026-12-08)

From the project root, Git Bash. Python deps: `confluent-kafka websockets requests pandas pyarrow duckdb pymongo`.

```bash
# 0. MongoDB: W5's container (start it only if missing)
docker start ftm-atlas || docker run -d --name ftm-atlas -p 27017:27017 mongodb/mongodb-atlas-local:latest

# 1. Broker and topics
cd src/streaming && docker compose up -d && cd ../..

# 2. Spark job in a container (MONGODB_URI defaults to host.docker.internal:27017; set MONGODB_URI= to skip Mongo)
cd src/streaming
MSYS_NO_PATHCONV=1 docker compose --profile spark run --rm --name spark-stream spark \
    --out data/stream/v2 --watchlist data/parquet/watchlist.parquet \
    --labels data/seeds/seeds.csv --contracts data/parquet/contract_flags.parquet
cd ../..

# 3. Live feed (another terminal)
ETH_WS_URL=wss://ethereum-rpc.publicnode.com ETH_HTTP_URL=https://ethereum-rpc.publicnode.com \
    python src/streaming/live_listener.py --run-minutes 25 --metrics-file data/stream/live_metrics.jsonl
python src/streaming/summarize_stream.py --source live --listener-metrics data/stream/live_metrics.jsonl

# 4. Unpaced replay of Bybit Feb 21-28 and the ask-it-twice
python src/streaming/replay_producer.py data/parquet/edges_raw.parquet --start 2025-02-21 --end 2025-03-01 --speedup 0
python src/streaming/check_replay.py --out data/stream/v2 --json data/stream/replay_check.json

# 5. Q8 check: a second job with the day-0 lists only (watchlist hop 0), replay topic only
MSYS_NO_PATHCONV=1 docker compose -f src/streaming/docker-compose.yml --profile spark run --rm --name spark-q8 spark \
    --sources replay --out data/stream/q8 --watchlist data/stream/q8/watchlist_hop0.parquet \
    --labels data/seeds/seeds.csv --contracts data/parquet/contract_flags.parquet --run-seconds 240
python queries/q8_stream_passthrough.py --out data/stream/q8

# 6. Paced demo replay of day 0 (rebased to now)
LOCAL=1 SPEEDUP=60 bash infra/replay_bybit.sh

# stop
docker stop spark-stream; cd src/streaming && docker compose down     # keeps ftm-atlas
```

`data/stream/q8/watchlist_hop0.parquet` is `data/parquet/watchlist.parquet WHERE hop = 0` (71 seeds). With the full watchlist almost every receiver in these edges is already listed, so Q8 needs the day-0 view to have unlisted wallets.

Notes:
* In Git Bash, `MSYS_NO_PATHCONV=1` stops MSYS rewriting container paths.
* Live starts at `latest`, replay at `earliest`. Checkpoints under `<out>/checkpoints/<source>_<query>` resume both after a restart.
* Each topic has its own queries and watermark (`--live-watermark 10 minutes`, `--replay-watermark 2 hours`). One watermark across both would mark all 2025 replay rows late.
* Native Windows Spark fails at start-up (loopback SocketException, see F22). Spark runs in `apache/spark:3.5.3-python3`.

## Cloud run (scripts written, not run by W4)

| Script | What it does |
|---|---|
| `infra/stream_up.sh` | Secrets to Secret Manager, code and static inputs to `gs://ftm-aml-2ca76245/stream/`, firewall `tcp:9092` from `10.128.0.0/9` only, VM `ftm-kafka` (e2-standard-2, startup script runs `infra/vm/docker-compose.yml`), single-node Dataproc `ftm-stream` (`--max-idle=30m`), job submit with `--max-failures-per-hour=3`, Kafka package, checkpoints on GCS. `STEP=<name>` runs one step |
| `infra/vm/docker-compose.yml` | Redpanda (advertised on the VM internal IP, port 9092), Console (127.0.0.1:8080), listener, replay producer; `restart: always` |
| `infra/replay_bybit.sh` | Paced replay of Bybit day 0 on the VM (`SPEEDUP=60` → about 24 min). `LOCAL=1` for the laptop |
| `infra/stream_down.sh` | Kills the job, deletes `ftm-stream`, stops `ftm-kafka` |

About $0.20/h for VM + single-node cluster (cost lines in `stream_up.sh`). vCPU quota: ftm-spark 12 + ftm-kafka 2 + ftm-stream 2 = 16. `STREAM_CLUSTER=ftm-spark` submits to the batch cluster.

On Dataproc the job runs with `--out gs://ftm-aml-2ca76245`, so the archive lands in `gs://ftm-aml-2ca76245/bronze/stream_archive/` and alerts in `gs://ftm-aml-2ca76245/gold/alerts/` (memo Section 2 layers). The MongoDB URI comes from secret `ftm-mongodb-uri-writer` (`--mongo-uri-secret`), read with gcloud on the driver.

Results and numbers: `docs/results/w4_streaming.md`.
