#!/usr/bin/env bash
# replay_bybit.sh: paced replay of Bybit day 0 (2025-02-21 UTC) into eth.transfers.replay for the demo.
# WRITTEN BY W4, NOT RUN BY W4 in the cloud. Runs the replay producer container on VM ftm-kafka over IAP SSH.
#
#   bash infra/replay_bybit.sh                 # 60x: 24 h of day 0 in about 24 min
#   SPEEDUP=120 bash infra/replay_bybit.sh
#   LOCAL=1 bash infra/replay_bybit.sh         # same replay into the local Redpanda (localhost:19092)
#
# Event times are rebased to now (--rebase-to-now). latency_s is then meaningful on the dashboard, and
# list dating treats every list as already published. Alert keys (tx_hash, address, alert_type) repeat
# across replays, so RESET=1 (default) first deletes earlier replay alerts written by the stream job
# (writer = w4_spark_score_stream, source = replay). The demo then shows them arriving again.
# Cost: no new resources. It uses the running VM and cluster.
set -euo pipefail
cd "$(dirname "$0")/.."
SPEEDUP=${SPEEDUP:-60}
START=${START:-2025-02-21}
END=${END:-2025-02-22}
RESET=${RESET:-1}
set -a; [ -f .env ] && . ./.env; set +a

if [ "$RESET" = 1 ]; then
  if [ "${LOCAL:-0}" = 1 ]; then
    URI="mongodb://localhost:27017/?directConnection=true"
  else
    URI=${ATLAS_URI_WRITER:-${MONGODB_URI_WRITER:?Atlas writer URI missing in .env}}
  fi
  MONGO_URI="$URI" python -c "
import os
from pymongo import MongoClient
c = MongoClient(os.environ['MONGO_URI'], serverSelectionTimeoutMS=10000)
r = c.aml.alerts.delete_many({'source': 'replay', 'writer': 'w4_spark_score_stream'})
print('deleted', r.deleted_count, 'earlier replay alerts')
"
fi

ARGS="--start $START --end $END --speedup $SPEEDUP --rebase-to-now --report-every 200"
if [ "${LOCAL:-0}" = 1 ]; then
  python src/streaming/replay_producer.py data/parquet/edges_raw.parquet --bootstrap localhost:19092 $ARGS
else
  gcloud --account=llamatrn212@gmail.com --project=project-2ca76245-f5c5-4ca6-924 \
    compute ssh ftm-kafka --zone "${ZONE:-us-central1-a}" --tunnel-through-iap --command \
    "cd /opt/ftm && sudo docker compose -f infra/vm/docker-compose.yml --env-file .env --profile replay run --rm replay /data/edges_bybit.parquet $ARGS"
fi
