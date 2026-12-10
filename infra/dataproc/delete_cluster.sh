#!/usr/bin/env bash
# Delete the W1 batch cluster and confirm nothing is left running.
# usage: bash infra/dataproc/delete_cluster.sh
set -uo pipefail
CLUSTER=${CLUSTER:-ftm-spark}
REGION=${REGION:-us-central1}
gcloud dataproc clusters delete "$CLUSTER" --region="$REGION" --quiet \
  --account="$GCP_ACCOUNT" --project="$GCP_PROJECT"
date -u +"deleted %Y-%m-%dT%H:%M:%SZ" | tee -a "$(dirname "$0")/cluster_log.txt"
gcloud dataproc clusters list --region="$REGION" --account="$GCP_ACCOUNT" --project="$GCP_PROJECT"
