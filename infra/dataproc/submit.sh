#!/usr/bin/env bash
# Submit one W1 PySpark job to the cluster. Code is read from gs://<bucket>/code/ (upload_inputs.sh).
# usage: bash infra/dataproc/submit.sh <script.py> [job args...]
#   e.g. bash infra/dataproc/submit.sh gold_hops.py --run ask_twice
# Driver output is appended to infra/dataproc/logs/<script>_<utc>.log; [metrics] lines hold the numbers.
set -euo pipefail
set -a; [ -f .env ] && . ./.env; set +a
CLUSTER=${CLUSTER:-ftm-spark}
REGION=${REGION:-us-central1}
B=gs://${GCS_BUCKET:?set GCS_BUCKET in .env}
S="$1"; shift
mkdir -p "$(dirname "$0")/logs"
LOG="$(dirname "$0")/logs/${S%.py}_$(date -u +%Y%m%dT%H%M%S).log"
T0=$(date +%s)
gcloud dataproc jobs submit pyspark "$B/code/$S" \
  --account="$GCP_ACCOUNT" --project="$GCP_PROJECT" \
  --cluster="$CLUSTER" --region="$REGION" --properties="${PROPS:-spark.sql.shuffle.partitions=96,spark.driver.memory=8g,spark.sql.autoBroadcastJoinThreshold=-1,spark.sql.adaptive.autoBroadcastJoinThreshold=-1}" --py-files="$B/code/sparkjob.py" --files="$B/code/q4_passthrough_base_rate.sql" \
  -- --base "$B" "$@" 2>&1 | tee "$LOG" | grep -E "^\[metrics\]|^\[hop\]|Error|Traceback|state:|finished" || true
echo "submit wall ${S} $*: $(( $(date +%s) - T0 )) s" | tee -a "$LOG"
