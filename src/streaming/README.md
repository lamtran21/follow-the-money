# Streaming: Kafka (Redpanda) → Spark Structured Streaming → alerts

```
replay_producer.py (Parquet edges) ─┐
                                    ├─► Redpanda topic eth.transfers ─► spark_score_stream.py ─► console
live_listener.py (newHeads + RPC) ──┘    (key = tx_hash, JSON edge)      broadcast watchlist join      Parquet data/stream/alerts/
                                                                         5-min window counts           Parquet data/stream/alert_counts_5m/
                                                                                                      MongoDB aml.alerts (if MONGODB_URI)
```

| File | Purpose |
|---|---|
| `docker-compose.yml` | Redpanda (Kafka API `localhost:19092`, inside the compose network `redpanda:9092`), Redpanda Console (http://localhost:8080), one-shot `init-topics` (creates `eth.transfers`, 3 partitions), optional `spark` service (profile `spark`) |
| `edge_schema.py` | Shared edge/watchlist column contract + JSON serializer |
| `make_synthetic.py` | Synthetic `edges.parquet` + `watchlist.parquet` (prints the expected alert count) |
| `replay_producer.py` | Parquet → Kafka in event-time order, `--speedup`, `--max-rows`, `--rebase-to-now` |
| `live_listener.py` | Ethereum `newHeads` WebSocket → `eth_getBlockByHash(full)` → edges → Kafka; reorg ring buffer |
| `spark_score_stream.py` | Structured Streaming job: parse, watermark, broadcast watchlist join, alerts, 5-min windows, sinks |
| `summarize_alerts.py` | Reads the alert Parquet output, prints counts and latency percentiles |

Edge schema (batch side output = Kafka message): `tx_hash, block_timestamp (UTC), block_number, from_address, to_address, asset ('ETH' or token contract), asset_symbol, amount (human units), source_table`.
Watchlist schema: `address, risk_score (0-1), hop, seed_category, seed_source`.

## Run

All commands are run from the project root unless noted. Python deps: `pip install -r requirements-streaming.txt`.

```bash
# 1. Broker
cd src/streaming && docker compose up -d && cd ../..        # Redpanda + Console + topic

# 2. Test data
python src/streaming/make_synthetic.py                      # -> data/stream/synthetic/

# 3. Spark job. Recommended: in a container (this is what was tested)
cd src/streaming
docker compose --profile spark run --rm --name spark-stream spark \
    --starting-offsets earliest --run-seconds 180 \
    --watchlist data/stream/synthetic/watchlist.parquet     # paths are relative to the project root (/work)
#    alternative (untested here, see "Windows note"):
#    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 src/streaming/spark_score_stream.py

# 4. Replay (another terminal, project root)
python src/streaming/replay_producer.py data/stream/synthetic/edges.parquet --speedup 120 --rebase-to-now
python src/streaming/summarize_alerts.py

# 5. Live (needs a node provider key)
export ETH_WS_URL=wss://eth-mainnet.g.alchemy.com/v2/<KEY>
export ETH_HTTP_URL=https://eth-mainnet.g.alchemy.com/v2/<KEY>
python src/streaming/live_listener.py --max-blocks 20

# MongoDB sink: export MONGODB_URI=... before step 3 (compose passes it through
# and pip-installs pymongo in the container only when it is set).

cd src/streaming && docker compose --profile spark down
```

Notes:
* In Git Bash, don't pass absolute `/work/...` paths to `docker compose run`. MSYS rewrites them to `C:/Program Files/Git/work/...`. Use relative paths, or set `MSYS_NO_PATHCONV=1`.
* With `--starting-offsets latest` (the default), each query resolves "latest" when its first micro-batch runs. Rows produced before that point are skipped. Either start the producer after the console shows `Batch: 0`, or use `earliest` on a fresh topic. One run here lost 52k of 200k rows to this race. Recreate the topic with `docker exec redpanda rpk topic delete eth.transfers && docker exec redpanda rpk topic create eth.transfers -p 3 -r 1`.
* `latency_s` is processing time minus event time. It only means something for live data, or for replays run with `--speedup 1 --rebase-to-now`. With speedup > 1, event time runs ahead of the wall clock and the value goes negative. With historical timestamps it is huge. `pipeline_latency_s` is processing time minus the Kafka ingest timestamp, and it is always meaningful. `processing_time` is Spark's micro-batch timestamp, so neither number includes the sink write. The Parquet commit added about 1–2 s per batch on the Windows bind mount.
* Window counts in Parquet use append mode, so a 5-minute window is written only after the watermark (default 10 min) passes its end. The console query (update mode) shows windows as they fill.
* The "from OR to" match explodes each edge into two (side, address) keys and does one broadcast equi-join. An earlier union-of-two-joins version made Spark read the topic twice (400,080 input rows for 200,040 edges).

### Windows note
Local PySpark 3.5.3 on this Windows 11 host fails at SparkContext start-up, before any winutils/HADOOP_HOME issue can come up. The error is `io.netty.channel.ChannelException: failed to open a new selector … java.io.IOException: Unable to establish loopback connection … SocketException: Invalid argument: connect` (JDK 17.0.2). It reproduces both inside and outside the agent sandbox, and with `-Djdk.net.unixdomain.tmpdir` set. On this machine the system `JAVA_HOME` (`C:\Program Files\Java\jdk-17.0.2\jdk-17.0.2`) is also stale; java actually lives in `C:\Program Files\jdk-17.0.2`. The workaround is the `spark` compose service (`apache/spark:3.5.3-python3`, Python 3.8). It also avoids winutils. Not tried: a newer JDK, or WSL.

Docker Desktop 4.47 also crashed at start-up on this machine, because of stale AF_UNIX socket files in `%LOCALAPPDATA%\Docker\run`. These files can't be deleted. Fix: quit Docker Desktop, rename the `run` folder (it was renamed to `run.stale-<ts>`), create an empty `run`, then restart. `docker.redpanda.com` also timed out on TLS, so the compose file uses the Docker Hub images `redpandadata/redpanda` and `redpandadata/console`.

## Status (honest)

| Piece | Status | Evidence (2026-11-15, laptop, Spark `local[*]` in Docker) |
|---|---|---|
| Redpanda + Console via compose, topic `eth.transfers` | **Ran** | `rpk topic list` shows 3 partitions. Console container started; the UI was not opened in a browser. |
| `make_synthetic.py` | **Ran** | 5,040 edges / 60 watchlist (expect 207 alerts); 200,040 edges / 600 watchlist (expect 8,829) |
| `replay_producer.py` | **Ran** | 5,040 rows at 120x: 60.0 s, 84 rows/s, 0 errors. 200,040 rows unpaced: 33–54k rows/s, 0 errors. 2,500 rows at 1x: 92.6 s. |
| `spark_score_stream.py`: Kafka source, JSON parse, watermark, broadcast join, console + Parquet sinks, 5-min window counts | **Ran end-to-end (in container)** | Alert counts matched expected exactly: **207/207**, **8,829/8,829**, **105/105**. 5-min windows were written to Parquet (81 finalized windows in the 2-hour replay). |
| Latency (real-time-paced replay, 1x, 27 rows/s, trigger 2 s) | **Measured** | Event → micro-batch: p50 **1.15 s**, p95 1.99 s, max 2.50 s (Parquet write not included) |
| Throughput (backlog drain of 200,040 edges, 4 concurrent queries sharing local cores) | **Measured** | About **13.5k edges/s** per query, averaged over busy time (peak batch about 24k/s). All 200,040 rows read once. |
| MongoDB foreachBatch sink | **Not run** | No `MONGODB_URI`. Code path untested; pymongo install in the container is untested. |
| `live_listener.py` | **Partially tested offline** | Missing env vars give a clear error, exit 1. `block_to_edges` (ETH value + USDT `transfer` calldata) and reorg detection were checked on fabricated blocks. Never connected to a node (no key). |
| Local (non-Docker) Spark on Windows | **Failed** | See the Windows note above |
