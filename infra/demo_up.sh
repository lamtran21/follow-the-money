#!/usr/bin/env bash
# demo_up.sh: start everything the Streamlit demo needs, locally. Run from Git Bash after Docker Desktop and Ollama are up.
#   bash infra/demo_up.sh          # containers, Spark stream job on live mainnet, live listener, dashboard
#   bash infra/demo_down.sh        # stop it all
# The Live feed page shows live mainnet alerts only. The Bybit case plays on the Incident replay page.
# Logs: data/stream/demo_*.log
set -euo pipefail
cd "$(dirname "$0")/.."
LOG=data/stream; mkdir -p "$LOG"
COMMON="--watchlist data/parquet/watchlist.parquet --labels data/seeds/seeds.csv --contracts data/parquet/contract_flags.parquet"

echo "1/4 containers"
docker start ftm-atlas ftm-neo4j redpanda redpanda-console >/dev/null

echo "2/4 Spark Structured Streaming job on the live topic"
cd src/streaming
MSYS_NO_PATHCONV=1 docker compose --profile spark run -d --rm --name spark-live spark \
  --sources live --out data/stream/demo_live $COMMON >/dev/null
cd ../..
echo "    waiting for the job to reach MongoDB"
for i in $(seq 1 60); do docker logs spark-live 2>&1 | grep -q "MongoDB sink enabled" && break; sleep 3; done
sleep 10   # first micro-batches

echo "3/4 live mainnet listener (public node)"
ETH_WS_URL=${ETH_WS_URL:-wss://ethereum-rpc.publicnode.com} ETH_HTTP_URL=${ETH_HTTP_URL:-https://ethereum-rpc.publicnode.com} \
  nohup python src/streaming/live_listener.py --run-minutes 180 --metrics-file "$LOG/demo_live_metrics.jsonl" > "$LOG/demo_listener.log" 2>&1 &

echo "4/4 dashboard on http://localhost:8501"
nohup streamlit run src/serve/app/app.py --server.headless true > "$LOG/demo_streamlit.log" 2>&1 &
echo "done. Live alerts land on the Live feed as matching transfers appear on mainnet."
