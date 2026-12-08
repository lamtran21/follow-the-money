#!/usr/bin/env bash
# Create the W1 batch cluster: 1 master + 2 workers, n2-standard-4 (12 vCPU), image 2.2 (Spark 3.5).
# Auto-deletes after 30 idle minutes (--max-idle=30m). Delete it with delete_cluster.sh when jobs finish.
# usage: bash infra/dataproc/create_cluster.sh
set -euo pipefail
CLUSTER=${CLUSTER:-ftm-spark}
REGION=${REGION:-us-central1}
B=${GCS_BUCKET:-ftm-aml-2ca76245}
gcloud dataproc clusters create "$CLUSTER" \
  --account=llamatrn212@gmail.com --project=project-2ca76245-f5c5-4ca6-924 \
  --region="$REGION" --image-version=2.2-debian12 \
  --master-machine-type=n2-standard-4 --master-boot-disk-size=100GB --master-boot-disk-type=pd-standard \
  --num-workers=2 --worker-machine-type=n2-standard-4 --worker-boot-disk-size=100GB --worker-boot-disk-type=pd-standard \
  --max-idle=30m --bucket="$B" --enable-component-gateway \
  --properties="spark:spark.sql.session.timeZone=UTC,spark:spark.sql.adaptive.enabled=true"
date -u +"created %Y-%m-%dT%H:%M:%SZ" | tee -a "$(dirname "$0")/cluster_log.txt"
