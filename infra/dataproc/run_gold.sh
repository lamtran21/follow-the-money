#!/usr/bin/env bash
# Run every W1 gold job in order on the cluster (silver must exist). Logs in infra/dataproc/logs/.
# usage: bash infra/dataproc/run_gold.sh [step ...]   (default: all steps)
set -uo pipefail
cd "$(dirname "$0")"
steps=("$@"); [ ${#steps[@]} -eq 0 ] && steps=(ask q3 jan prod bta btb naive fprod fbta fbtb wl)
for s in "${steps[@]}"; do
  case $s in
    ask)   bash submit.sh gold_hops.py --run ask_twice ;;
    q3)    bash submit.sh q3_hop_expansion.py --hops 2 ;;
    jan)   bash submit.sh gold_hops.py --run prod --data-end 2025-02-01 --tag jan ;;
    prod)  bash submit.sh gold_hops.py --run prod ;;
    bta)   bash submit.sh gold_hops.py --run backtest_a ;;
    btb)   bash submit.sh gold_hops.py --run backtest_b ;;
    naive) bash submit.sh gold_hops.py --run naive_a ;;
    fprod) bash submit.sh gold_features.py --run prod --population q4_passthrough_base_rate.sql ;;
    fbta)  bash submit.sh gold_features.py --run backtest_a ;;
    fbtb)  bash submit.sh gold_features.py --run backtest_b ;;
    wl)    bash submit.sh watchlist.py --run prod ;;
  esac
done
