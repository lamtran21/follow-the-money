#!/usr/bin/env bash
# Upload label, seed and price inputs plus the Spark code to GCS. Free (storage only).
# usage: bash infra/dataproc/upload_inputs.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
B=gs://${GCS_BUCKET:?set GCS_BUCKET in .env}
gcloud storage cp data/seeds/seeds.csv data/labels/labels_all.csv data/labels/exits.csv "$B/bronze/labels/"
gcloud storage cp data/seeds/incidents/phemex.csv data/seeds/incidents/infini.csv "$B/bronze/labels/incidents/"
gcloud storage cp data/labels/prices_daily.csv "$B/bronze/prices/prices_daily.csv"
gcloud storage cp src/silver/*.py src/gold/*.py queries/q4_passthrough_base_rate.sql queries/q3_hop_expansion.py "$B/code/" 2>/dev/null || \
gcloud storage cp src/silver/*.py src/gold/*.py queries/q4_passthrough_base_rate.sql "$B/code/"
