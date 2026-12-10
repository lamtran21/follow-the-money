#!/usr/bin/env bash
# stream_down.sh: stop paying for the stream. Kills the streaming job, deletes Dataproc cluster
# ftm-stream, stops VM ftm-kafka.
# WRITTEN BY W4, NOT RUN BY W4. GCS data, checkpoints and secrets stay. A stopped VM costs only
# its 30 GB disk (about $0.004/h). DELETE_VM=1 deletes the VM and its disk too.
#   bash infra/stream_down.sh
set -euo pipefail
ACCOUNT=${GCP_ACCOUNT:?set GCP_ACCOUNT in .env}
PROJECT=${GCP_PROJECT:?set GCP_PROJECT in .env}
REGION=us-central1
ZONE=${ZONE:-us-central1-a}
CLUSTER=${STREAM_CLUSTER:-ftm-stream}
G="gcloud --account=$ACCOUNT --project=$PROJECT"

for j in $($G dataproc jobs list --cluster "$CLUSTER" --region $REGION --state-filter=active \
            --format='value(reference.jobId)' 2>/dev/null); do
  echo "killing job $j"
  $G dataproc jobs kill "$j" --region $REGION --quiet || true
done
if [ "$CLUSTER" = ftm-stream ]; then
  $G dataproc clusters delete "$CLUSTER" --region $REGION --quiet || echo "cluster $CLUSTER not found"
fi
if [ "${DELETE_VM:-0}" = 1 ]; then
  $G compute instances delete ftm-kafka --zone "$ZONE" --quiet || true
else
  $G compute instances stop ftm-kafka --zone "$ZONE" --quiet || echo "VM ftm-kafka not found"
fi
echo "stream down"
