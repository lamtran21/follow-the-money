#!/usr/bin/env bash
# Download small gold outputs to data/gold/ (single Parquet files, merged with DuckDB) for W3/W4/W5 and Q9.
# usage: bash infra/dataproc/download_gold.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
B=gs://${GCS_BUCKET:?set GCS_BUCKET in .env}
T=data/gold/_dl; rm -rf "$T"; mkdir -p "$T" data/gold/backtest data/gold/metrics
for p in hop_edges/run=prod hop_nodes/run=prod wallet_features/run=prod watchlist silver_labels \
         hop_nodes/run=backtest_a hop_nodes/run=backtest_b hop_nodes/run=naive_a hop_nodes/run=ask_twice \
         wallet_features/run=backtest_a wallet_features/run=backtest_b population_passthrough q4_spotcheck; do
  src="$B/gold/$p"; [ "$p" = silver_labels ] && src="$B/silver/labels"
  mkdir -p "$T/$p"; gcloud storage cp -r "$src/*" "$T/$p/" -q || echo "missing $p"
done
gcloud storage cp -r "$B/gold/metrics/*" data/gold/metrics/ -q || true
q() { duckdb -c "SET TimeZone='UTC'; COPY ($1) TO '$2' (FORMAT PARQUET)" || echo "skip $2"; }
q "SELECT * FROM '$T/hop_edges/run=prod/*.parquet' WHERE incident_id='bybit_2025_02_21'" data/gold/hop_edges_bybit.parquet
q "SELECT * FROM '$T/hop_edges/run=prod/*.parquet'" data/gold/hop_edges_all.parquet
q "SELECT * FROM '$T/hop_nodes/run=prod/*.parquet'" data/gold/hop_nodes.parquet
q "SELECT * FROM '$T/wallet_features/run=prod/*.parquet'" data/gold/wallet_features.parquet
q "SELECT * FROM '$T/watchlist/*.parquet'" data/gold/watchlist.parquet
q "SELECT * FROM '$T/silver_labels/*.parquet'" data/gold/silver_labels.parquet
q "SELECT * FROM '$T/hop_nodes/run=backtest_a/*.parquet'" data/gold/backtest/hop_nodes_backtest_a.parquet
q "SELECT * FROM '$T/hop_nodes/run=backtest_b/*.parquet'" data/gold/backtest/hop_nodes_backtest_b.parquet
q "SELECT * FROM '$T/hop_nodes/run=naive_a/*.parquet'" data/gold/backtest/naive_hop_nodes_A.parquet
q "SELECT * FROM '$T/wallet_features/run=backtest_a/*.parquet'" data/gold/backtest/wallet_features_backtest_a.parquet
q "SELECT * FROM '$T/wallet_features/run=backtest_b/*.parquet'" data/gold/backtest/wallet_features_backtest_b.parquet
q "SELECT * FROM '$T/hop_nodes/run=ask_twice/*.parquet'" data/gold/hop_nodes_ask_twice.parquet
du -sh data/gold
