#!/usr/bin/env bash
# stream_up.sh: bring up the cloud stream. Live Ethereum -> Redpanda on GCE VM ftm-kafka
# -> Spark Structured Streaming on Dataproc -> MongoDB Atlas aml.alerts + GCS bronze/gold.
#
# WRITTEN BY W4, NOT RUN BY W4 (rule 3). The lead agent or Lam runs it.
#
#   bash infra/stream_up.sh              # everything: secrets, upload, firewall, VM, cluster, job
#   STEP=job bash infra/stream_up.sh     # one step only: secrets|upload|firewall|vm|cluster|job
#
# Account, project and bucket come from .env (GCP_ACCOUNT, GCP_PROJECT, GCS_BUCKET).
# Needs in .env: ETH_WS_URL, ETH_HTTP_URL (Alchemy), ATLAS_URI_WRITER or MONGODB_URI_WRITER, GCS_BUCKET.
#
# Cost per hour (us-central1 on-demand list prices, estimate):
#   ftm-kafka  e2-standard-2 VM                       $0.067
#              30 GB pd-balanced disk                 $0.004
#   ftm-stream Dataproc single node n2-standard-2     $0.097 VM + $0.020 Dataproc fee (2 vCPU x $0.01)
#              100 GB pd-standard boot disk           $0.006
#   GCS archive writes and checkpoints                < $0.01
#   Total                                             about $0.20/h, about $4.80/day
#   With STREAM_CLUSTER=ftm-spark (reuse the W1 batch cluster) the VM is the only new cost: about $0.07/h.
# vCPU quota is 16 global: ftm-spark 12 + ftm-kafka 2 + ftm-stream 2 = 16. A bigger ftm-stream does not
# fit while ftm-spark runs. Reuse ftm-spark in that case (STREAM_CLUSTER=ftm-spark).
set -euo pipefail
cd "$(dirname "$0")/.."

ACCOUNT=${GCP_ACCOUNT:?set GCP_ACCOUNT in .env}
PROJECT=${GCP_PROJECT:?set GCP_PROJECT in .env}
REGION=us-central1
ZONE=${ZONE:-us-central1-a}
set -a; [ -f .env ] && . ./.env; set +a
BUCKET=${GCS_BUCKET:?set GCS_BUCKET in .env}
VM=ftm-kafka
CLUSTER=${STREAM_CLUSTER:-ftm-stream}
SPARK_KAFKA_PKG=${SPARK_KAFKA_PKG:-org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1}   # Dataproc 2.2 = Spark 3.5.1
WATCHLIST=${WATCHLIST:-gs://$BUCKET/gold/watchlist/}      # W1 output; the upload step falls back to the local file
LABELS=${LABELS:-gs://$BUCKET/stream/static/seeds.csv}
CONTRACTS=${CONTRACTS:-gs://$BUCKET/stream/static/contract_flags.parquet}
STEP=${STEP:-all}
G="gcloud --account=$ACCOUNT --project=$PROJECT"

step() { [ "$STEP" = all ] || [ "$STEP" = "$1" ]; }

# ---- 1. secrets in Secret Manager (values are never echoed) ----
if step secrets; then
  $G services enable secretmanager.googleapis.com dataproc.googleapis.com compute.googleapis.com
  put_secret() {  # name value
    if ! $G secrets describe "$1" >/dev/null 2>&1; then
      $G secrets create "$1" --replication-policy=automatic >/dev/null
    fi
    printf '%s' "$2" | $G secrets versions add "$1" --data-file=- >/dev/null
    echo "secret $1 updated"
  }
  put_secret ftm-eth-ws-url "${ETH_WS_URL:?ETH_WS_URL missing in .env}"
  put_secret ftm-eth-http-url "${ETH_HTTP_URL:?ETH_HTTP_URL missing in .env}"
  put_secret ftm-mongodb-uri-writer "${ATLAS_URI_WRITER:-${MONGODB_URI_WRITER:?Atlas writer URI missing in .env}}"
  SA=$($G iam service-accounts list --filter="email~compute@developer.gserviceaccount.com" --format="value(email)")
  for s in ftm-eth-ws-url ftm-eth-http-url ftm-mongodb-uri-writer; do
    $G secrets add-iam-policy-binding "$s" --member="serviceAccount:$SA" \
      --role=roles/secretmanager.secretAccessor >/dev/null
  done
fi

# ---- 2. code and static inputs to GCS ----
if step upload; then
  tar czf /tmp/ftm_streaming.tgz src/streaming infra/vm
  $G storage cp /tmp/ftm_streaming.tgz "gs://$BUCKET/stream/code/ftm_streaming.tgz"
  $G storage cp src/streaming/spark_score_stream.py "gs://$BUCKET/stream/code/spark_score_stream.py"
  $G storage cp data/seeds/seeds.csv "$LABELS"
  $G storage cp data/parquet/contract_flags.parquet "$CONTRACTS"
  $G storage cp data/parquet/edges_raw.parquet "gs://$BUCKET/stream/replay/edges_bybit.parquet"
fi
if ! $G storage ls "$WATCHLIST" >/dev/null 2>&1; then
  WATCHLIST=gs://$BUCKET/stream/static/watchlist.parquet
  if step upload; then $G storage cp data/parquet/watchlist.parquet "$WATCHLIST"; fi
  echo "gold/watchlist not found; using $WATCHLIST"
fi

# ---- 3. firewall: Kafka 9092 from the VPC only, SSH from IAP only ----
if step firewall; then
  if ! $G compute firewall-rules describe ftm-kafka-internal >/dev/null 2>&1; then
    $G compute firewall-rules create ftm-kafka-internal --network=default --direction=INGRESS \
      --allow=tcp:9092 --source-ranges=10.128.0.0/9 --target-tags=ftm-kafka
  fi
  if ! $G compute firewall-rules describe ftm-iap-ssh >/dev/null 2>&1; then
    $G compute firewall-rules create ftm-iap-ssh --network=default --direction=INGRESS \
      --allow=tcp:22 --source-ranges=35.235.240.0/20 --target-tags=ftm-kafka
  fi
fi

# ---- 4. VM ftm-kafka with a startup script (runs on every boot) ----
if step vm; then
  cat > /tmp/ftm_kafka_startup.sh <<STARTUP
#!/bin/bash
# Installs Docker once, pulls code, writes .env from Secret Manager, starts the compose stack.
set -e
if ! command -v docker >/dev/null; then
  apt-get update -y && apt-get install -y ca-certificates curl
  curl -fsSL https://get.docker.com | sh
fi
mkdir -p /opt/ftm/data && cd /opt/ftm
gcloud storage cp gs://$BUCKET/stream/code/ftm_streaming.tgz /tmp/ && tar xzf /tmp/ftm_streaming.tgz -C /opt/ftm
gcloud storage cp gs://$BUCKET/stream/replay/edges_bybit.parquet /opt/ftm/data/edges_bybit.parquet
IP=\$(curl -s -H 'Metadata-Flavor: Google' http://metadata.google.internal/computeMetadata/v1/instance/network-interfaces/0/ip)
umask 077
{
  echo "INTERNAL_IP=\$IP"
  echo "ETH_WS_URL=\$(gcloud secrets versions access latest --secret=ftm-eth-ws-url)"
  echo "ETH_HTTP_URL=\$(gcloud secrets versions access latest --secret=ftm-eth-http-url)"
} > /opt/ftm/.env
docker compose -f infra/vm/docker-compose.yml --env-file /opt/ftm/.env up -d --build
STARTUP
  if ! $G compute instances describe $VM --zone "$ZONE" >/dev/null 2>&1; then
    $G compute instances create $VM --zone "$ZONE" --machine-type e2-standard-2 \
      --image-family debian-12 --image-project debian-cloud \
      --boot-disk-size 30GB --boot-disk-type pd-balanced \
      --tags ftm-kafka --scopes cloud-platform \
      --metadata-from-file startup-script=/tmp/ftm_kafka_startup.sh
  else
    $G compute instances add-metadata $VM --zone "$ZONE" --metadata-from-file startup-script=/tmp/ftm_kafka_startup.sh
    $G compute instances start $VM --zone "$ZONE" || true
  fi
fi
KAFKA_IP=$($G compute instances describe $VM --zone "$ZONE" --format='value(networkInterfaces[0].networkIP)')
echo "Kafka bootstrap: $KAFKA_IP:9092"

# ---- 5. Dataproc cluster ftm-stream (single node) ----
if step cluster && [ "$CLUSTER" = ftm-stream ]; then
  if ! $G dataproc clusters describe "$CLUSTER" --region $REGION >/dev/null 2>&1; then
    $G dataproc clusters create "$CLUSTER" --region $REGION --zone "$ZONE" \
      --single-node --master-machine-type n2-standard-2 --master-boot-disk-size 100GB \
      --image-version 2.2-debian12 --scopes cloud-platform \
      --max-idle=30m --max-age=96h \
      --properties "dataproc:pip.packages=pymongo==4.10.1"
  fi
fi

# ---- 6. streaming job: checkpoints on GCS, driver restarted up to 3 times per hour ----
if step job; then
  $G dataproc jobs submit pyspark "gs://$BUCKET/stream/code/spark_score_stream.py" \
    --cluster "$CLUSTER" --region $REGION --max-failures-per-hour=3 \
    --properties "spark.jars.packages=$SPARK_KAFKA_PKG,spark.sql.shuffle.partitions=4" \
    --async -- \
    --no-packages --bootstrap "$KAFKA_IP:9092" \
    --watchlist "$WATCHLIST" --labels "$LABELS" --contracts "$CONTRACTS" \
    --out "gs://$BUCKET" --checkpoints "gs://$BUCKET/checkpoints/stream_v1" \
    --mongo-uri-secret ftm-mongodb-uri-writer --trigger "5 seconds"
  echo "submitted; check: $G dataproc jobs list --cluster $CLUSTER --region $REGION --state-filter=active"
fi
