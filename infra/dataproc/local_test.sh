#!/usr/bin/env bash
# Run one W1 Spark job locally in Docker (native Windows Spark fails, F22).
# usage: bash infra/dataproc/local_test.sh <local_base_dir> <script.py> [args...]
#   e.g. bash infra/dataproc/local_test.sh /c/tmp/base silver_transfers.py
# The base dir is mounted at /data; src/silver, src/gold and queries are mounted at /code.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd -W 2>/dev/null || pwd)"
BASE="$1"; shift; SCRIPT="$1"; shift
MSYS_NO_PATHCONV=1 docker run --rm -u root \
  -v "$BASE:/data" -v "$ROOT/src/silver:/code/silver" -v "$ROOT/src/gold:/code/gold" -v "$ROOT/queries:/code/queries" \
  -w /code/silver apache/spark:3.5.3-python3 \
  bash -c "cp /code/gold/*.py /tmp/ && cp /code/silver/*.py /tmp/ && cd /tmp && \
    /opt/spark/bin/spark-submit --master 'local[4]' --driver-memory 6g /tmp/$SCRIPT --base /data $*"
