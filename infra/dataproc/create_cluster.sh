#!/usr/bin/env bash
# Create the W1 batch cluster: 1 master + 2 workers, n2-standard-4 (12 vCPU), image 2.2 (Spark 3.5).
# Auto-deletes after 30 idle minutes (--max-idle=30m) or 3 hours (--max-age=3h). Workers use 120 GB pd-balanced (SSD quota 300 GB)
# disks: the first run on 100 GB pd-standard spent most of its time on shuffle and cache disk I/O. Delete it with delete_cluster.sh when jobs finish.
# usage: bash infra/dataproc/create_cluster.sh
set -euo pipefail
set -a; [ -f .env ] && . ./.env; set +a
CLUSTER=${CLUSTER:-ftm-spark}
REGION=${REGION:-us-central1}
B=${GCS_BUCKET:?set GCS_BUCKET in .env}
gcloud dataproc clusters create "$CLUSTER" \
  --account="$GCP_ACCOUNT" --project="$GCP_PROJECT" \
  --region="$REGION" --image-version=2.2-debian12 \
  --master-machine-type=n2-standard-4 --master-boot-disk-size=50GB --master-boot-disk-type=pd-balanced \
  --num-workers=2 --worker-machine-type=n2-standard-4 --worker-boot-disk-size=120GB --worker-boot-disk-type=pd-balanced \
  --max-idle=30m --max-age=3h --bucket="$B" --enable-component-gateway \
  --properties="spark:spark.sql.session.timeZone=UTC,spark:spark.sql.adaptive.enabled=true"
date -u +"created %Y-%m-%dT%H:%M:%SZ" | tee -a "$(dirname "$0")/cluster_log.txt"
