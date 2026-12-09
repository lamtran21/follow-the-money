# W1 Batch results

Status: DONE 2026-12-09 03:37 UTC. All Dataproc clusters deleted (`gcloud dataproc clusters list --region=us-central1` → "Listed 0 items.").

Headline numbers:
- Bronze: 154,377,978 transfers (Q1 2025) + 109,964,621 contract addresses, 25.3 GB Parquet on GCS; 206.6 GB BigQuery billed for the export.
- Silver: 154,377,978 transfers (0 duplicates, 3,449,770 dust), 19,542,368 addresses, 2,950 labels.
- Ask-it-twice in Spark: **7,161 = 2,372 + 4,789** with two independent Spark methods, equal to F10.
- Gold prod: 10,201 wallets, 44,036 hop edges over 3 incidents, hops 1–3.
- Backtest A: recall of the 51 FBI wallets 82.4% / 84.3% / 100% at hop 1 / 2 / 3, all 51 reached before the PSA, median lead 104.2 h (4.3 days). Precision@51/100/500 = 0 / 0 / 0 by the frozen risk score; 0.863 / 0.51 / 0.102 when ranked by tainted ETH-eq.
- Backtest B (Phemex): recall 4/4 at hop 1, median lead 11.8 h.
- Q4: pass-through share 47.0% of 2.32M EOAs against 88.9% of Bybit hop-1 EOAs, lift 1.89.
- Cost: BigQuery 225.0 GB billed by W1 (December total about 236 GB of the 1 TiB free tier); Dataproc about $4.1 (5.8 cluster-hours).

## Cost

| Item | Number | Command / source |
|---|---|---|
| BigQuery billed in Dec before W1 | 2.31 GiB (1 job) | `INFORMATION_SCHEMA.JOBS_BY_PROJECT`, region-us, label `w1_dec_usage_check` |
| BigQuery billed in Nov | 138.68 GiB (1,222 jobs) | same query |
| W1 BigQuery billed, total | 225.0 GB (exports 206.6, Q2 13.6, Q9 hand check 4.8, usage check 0.02) | `data/bq_cost_log.csv`, labels `w1_*` |
| Rejected EXPORT DATA job (b7cc9b53…) | 0 bytes billed | `bytesBilledLimitExceeded`, see Bug 1 |
| Dataproc cluster 1 | 2026-12-08 21:21:55 → 23:50 UTC, ~2.5 h, about $1.75 | `infra/dataproc/cluster_log.txt`, `gcloud dataproc operations list` |
| Dataproc cluster 2 | 2026-12-09 00:17:19 → 03:37:06 UTC (deleted by `infra/dataproc/delete_cluster.sh`), 3.33 h, about $2.37 | `infra/dataproc/cluster_log.txt` |
| **Dataproc total** | **5.8 cluster-hours, about $4.1** (disks add under $0.10) | |
| Dataproc rate used for estimates | ~$0.71/h = 3 × n2-standard-4 ($0.194/h) + Dataproc fee 12 vCPU × $0.01/h | GCP list prices, us-central1 |

## Bucket

`gs://ftm-aml-2ca76245` (us-central1, STANDARD, uniform access). `GCS_BUCKET=ftm-aml-2ca76245` was added to `.env` (the key was absent).

## Bronze (BigQuery → GCS), 2026-12-08

Command: `python src/bronze/export_bigquery.py` (query `queries/q1_bronze_export.sql`). Stats: `data/bronze_export_stats.csv`.

| Slice | Dry-run GB | Billed GB | Rows | Staging table GB | Parquet files | Query s | Extract s |
|---|---|---|---|---|---|---|---|
| eth_value_edges month=2025-01 | 60.69 | 60.23 | 52,544,477 | 12.17 | 196 | 10 | 13 |
| eth_value_edges month=2025-02 | 62.28 | 61.82 | 50,053,957 | 11.64 | 187 | 13 | 22 |
| eth_value_edges month=2025-03 | 79.17 | 78.70 | 51,779,544 | 12.06 | 194 | 10 | 20 |
| contracts (all history, one row per address) | 5.86 | 5.86 | 109,964,621 | 5.83 | 176 | 9 | 18 |
| **Total** | 207.99 | 206.61 | **154,377,978 transfers** | | 753 | | |

Bronze on GCS: 25.3 GB Parquet (`gcloud storage du -s gs://ftm-aml-2ca76245/bronze/`). Spark read 154,377,978 rows from `bronze/eth_value_edges/` (silver_transfers `bronze_rows`), equal to the sum of the three staging tables.

Staging tables `aml.bronze_edges_2025_0{1,2,3}` and `aml.bronze_contracts` expire 3 days after creation (2026-12-11).

## Q2 (BigQuery windows): Bybit hop-1 dwell, check vs F16 — MATCHES

Command: `gcp.run(queries/q2_first_funded_dwell.sql, max_gb=40, label='w1_q2_first_funded_dwell')`. 13.58 GB billed, 4.1 s. Result `queries/results/Q2.csv`.

| | wallets | forwarded | median dwell h | p90 dwell h | median out/in | share 0.95–1.05 |
|---|---|---|---|---|---|---|
| Q2 (BigQuery over Dec bronze copy) | 2,368 | 2,368 | 0.08 | 0.5 | 1.000 | 0.917 |
| F16 (DuckDB, Nov extraction) | 2,368 | 2,368 | 0.08 | 0.5 | 1.000 | 0.917 |

2,329 of 2,368 wallets have an outflow as the very next event after the first tainted inflow (LEAD).

## Silver

| Job | Status | Numbers | Command |
|---|---|---|---|
| silver_labels | DONE on Dataproc, 34.5 s job / 75 s submit | 2,950 rows, 2,855 addresses, 2,705 November seed addresses; Bybit 51 laundering + 1 exploiter; Phemex 1 exploiter + 4 laundering; Infini 1 + 1; 90 Tornado Cash | `bash infra/dataproc/submit.sh silver_labels.py` |
| silver_transfers (run 1) | FAILED to finish: cluster auto-deleted 23:50 UTC after 2 h 26 min | bronze_rows 154,377,978; deduped_rows 154,377,978 (no duplicate edge_id) | see Bug 2 |
| silver_transfers (run 2, January) | DONE, 524 s job / 570 s submit, cluster 2 | 52,544,477 in = 52,544,477 out (no duplicate edge_id hash); 853,313 dust rows; 0 rows without eth_eq; 31 days; shuffle 561 MB; input 19.6 GB; 4,681 tasks; 4 executors × 2 cores | `bash infra/dataproc/submit.sh silver_transfers.py --months 2025-01` |
| silver_transfers (Feb) | DONE, 482 s job | 50,053,957 in = out; 1,155,813 dust; 0 without eth_eq; 28 days; shuffle 538 MB; input 18.8 GB; ratios wstETH 1.19366 (8,603 txs), mETH 1.05732 (321), cmETH = mETH (167) | `bash infra/dataproc/submit.sh silver_transfers.py --months 2025-02` |
| silver_transfers (Mar) | DONE, 521 s job | 51,779,544 in = out; 1,440,644 dust; 0 without eth_eq; 31 days; shuffle 553 MB; input 19.6 GB; ratios wstETH 1.19696 (6,921 txs), mETH 1.06067 (361), cmETH = mETH (178) | `bash infra/dataproc/submit.sh silver_transfers.py --months 2025-03` |
| **silver_transfers total** | 3 jobs, 1,527 s (25.5 min) | **154,377,978 rows**, 3,449,770 dust (2.2%), 0 duplicates. One 154M-row job was projected at ~26 min from January, over the 20 min rule, so it ran as one job per month | |
| silver_addresses | DONE, 669 s job | input 150,928,208 non-dust rows (= 154,377,978 − 3,449,770); **19,542,368 addresses**; 550,443 contracts; 1,934 with > 500 distinct receivers; 15,334,476 senders, 9,632,012 (62.8%) with out-degree 1; shuffle 29.2 GB | `bash infra/dataproc/submit.sh silver_addresses.py` |

On GCS now: `bronze/` (complete), `silver/{labels,transfers,addresses,prices_daily,asset_ratios}/` (complete), `code/`, `gold/metrics/`.

Incident during the run: a duplicate submit chain started a second February job (0795217d…) at 00:28 UTC. It was cancelled after 7 min, before commit; a stray January rerun (9fde56b7…) was cancelled after 10 s. The silver_addresses input count (150,928,208 = all rows minus dust) confirms every month is intact.

## Ask-it-twice, method 3 (Spark on Dataproc) — MATCHES

Command: `bash infra/dataproc/run_gold.sh ask` (= `gold_hops.py --run ask_twice`). Bybit seeds from the November seeds.csv (52), Feb 21 00:00 – Mar 11 00:00 UTC, hops ≤ 2, dust kept, November blocked set.

| method | total | hop 1 | hop 2 |
|---|---|---|---|
| Spark DataFrame frontier loop (`gold_hops --run ask_twice`), Dec bronze | **7,161** | 2,372 | 4,789 |
| Spark SQL staged joins (`queries/q3_hop_expansion.py --hops 2`), 308 s job, 15.7 GB shuffle | **7,161** | 2,372 | 4,789 |
| BigQuery staged SQL (F10) | 7,161 | 2,372 | 4,789 |
| DuckDB recursive walk (F10) | 7,161 | 2,372 | 4,789 |

Run details: input 32,241,668 silver rows in the window; hop 1 kept 4,475 edges (247 s); hop 2: 2,372 frontier wallets, 4 contracts pruned, 0 hubs, 0 labelled, 2,368 expanded, 7,919 edges kept, 4,892 next frontier (4,789 new + 103 re-reached earlier) (555 s). Job wall 1,278 s. This run read every silver partition at each pass; later runs add block_date partition pruning and narrow hop columns (Bug 4).

## Gold hops, prod (all incidents, incident date → Apr 1, hops 1–3)

Command: `bash infra/dataproc/run_gold.sh prod` (job 1420cfbb…). Input 114,194,719 non-dust silver rows (Jan 23 – Mar 31). Wall 938 s; input read 66.0 GB over all passes; shuffle 138 MB.

| incident | seeds | hop 1 | hop 2 | hop 3 |
|---|---|---|---|---|
| Bybit | 52 | 2,372 | 4,792 | 2,745 |
| Phemex | 5 | 39 | 101 | 126 |
| Infini | 2 | 9 | 2 | 15 |

Total 10,201 non-seed wallets, 44,036 hop edges. Per hop: hop 1 122 s (4,602 edge keys); hop 2 247 s (12 hubs, 16 contracts, 1 labelled pruned); hop 3 246 s (32 hubs, 55 contracts, 6 labelled pruned; 30,569 edge keys). Bybit hop 2 is 4,792 here against 4,789 in the ask-it-twice run: this run drops dust, runs to Apr 1 and blocks the full label table.

## Runtime growth (gold_hops prod, same code and cluster)

| run | data window | input rows | wallets found | wall |
|---|---|---|---|---|
| `gold_hops.py --run prod --data-end 2025-02-01 --tag jan` | Jan 23 – Jan 31 | 14,957,675 | 14 (Phemex 11 / 3) | 261 s |
| `gold_hops.py --run prod` | Jan 23 – Mar 31 | 114,194,719 | 10,201 | 938 s |

7.6× the rows took 3.6× the time. Each hop is one or two scans of silver; fixed per-job overhead (session start, label and contract reads, plan cuts to GCS) is about 2 minutes.

## Watchlist

`bash infra/dataproc/run_gold.sh wl`: 12,787 rows (9,983 downstream EOAs, 2,530 ScamSniffer, 215 OFAC, 59 incident seeds), 4,807 with risk ≥ 0.9, version `w1_2026-12-09`. 26 s.

## Gold hops, backtest runs

| run | seed | input rows | hop 1 | hop 2 | hop 3 | pruned at hop 3 (hubs / contracts) | edges | wall |
|---|---|---|---|---|---|---|---|---|
| backtest_a | Bybit exploiter 0x47666fab…86e2 from 2025-02-21 14:16:11 | 64,537,760 | 57 | 2,061 | 4,582 | 2 / 6 | 11,577 | 599 s |
| backtest_b | Phemex exploiter 0x5b34414e…7e22 from 2025-01-23 | 114,194,719 | 10 | 36 | 98 | 7 / 7 | 273 edge keys | 903 s submit |

Commands: `bash infra/dataproc/run_gold.sh bta btb`.

## Gold wallet features (prod) and Q4 pass-through base rate

Command: `bash infra/dataproc/run_gold.sh fprod` (= `gold_features.py --run prod --population q4_passthrough_base_rate.sql`). 10,260 rows (10,201 wallets + 59 seeds). Wall 993 s; input 32.1 GB; shuffle 11.6 GB.

EOA wallets by incident and hop (pass-through = first outflow ≤ 30 min after first taint, out/in 0.95–1.05, ≥ 1 ETH-eq in):

| incident | hop | EOAs | median dwell min | share out/in 0.95–1.05 | share pass-through | risk ≥ 0.9 |
|---|---|---|---|---|---|---|
| Bybit | 1 | 2,368 | 4.8 | 99.6% | 89.0% | 1,980 |
| Bybit | 2 | 4,747 | 2.4 | 98.8% | 89.8% | 0 |
| Bybit | 3 | 2,703 | 2.6 | 93.6% | 77.4% | 0 |
| Phemex | 1 | 34 | 5.4 | 97.1% | 76.5% | 23 |
| Phemex | 2 | 91 | 21.2 | 95.6% | 57.1% | 0 |
| Phemex | 3 | 110 | 28.8 | 85.5% | 40.9% | 0 |
| Infini | 1 / 2 / 3 | 2 / 2 / 14 | 0.2 / 66.2 / 1.6 | | 0 / 0 / 28.6% | 0 |

Risk ≥ 0.9 occurs only at hop 1 because the hop weight is 0.8 at hop 2 and 0.6 at hop 3.

**Q4 (Spark SQL, `queries/q4_passthrough_base_rate.sql`, result `queries/results/Q4.csv`):**

| cohort | wallets (≥ 1 ETH-eq in, Q1 2025) | pass-through | share | median dwell min | share out/in 0.95–1.05 |
|---|---|---|---|---|---|
| all EOAs, Q1 2025 | 2,318,552 | 1,090,368 | **47.0%** | 17.6 | 76.6% |
| Bybit hop-1 EOAs | 2,368 | 2,105 | **88.9%** | 5.0 | 99.9% |

Lift = 88.9% / 47.0% = **1.89**. The signature is common in normal traffic: 1.09M EOAs forward 95–105% of their inflow within 30 minutes (likely exchange deposit addresses that sweep to hot wallets). It separates tainted hop-1 wallets from the population by a factor of 1.9 only, so it works as a feature inside the graph score and is weak as a stand-alone alert. Spot check: 10 of 10 random pass-through wallets recomputed from raw silver rows agree (`gold/q4_spotcheck`). Both cohorts use the population definition (anchored at the first inflow in Q1); the per-incident table above anchors at the first tainted inflow.

## Bugs found

1. **EXPORT DATA over the public views is checked against the unpruned view size.** The January job was rejected: "Query exceeded limit for bytes billed: 100000000000. 5441535868928 or higher required." The plain SELECT dry-runs at 60.69 GB. Fix: query job into a staging table (pruned, ~60 GB/month), then a free extract job to GCS. The 100 GB cap stopped the job before any billing.
2. **silver_transfers run 1 was disk-bound.** From the Spark event log (`spark-job-history/application_1796764863567_0002.inprogress`): the full-width `dropDuplicates` shuffled 32.9 GB (stage 7, 2,486 s), and `persist()` cached all 154M wide rows on 100 GB pd-standard disks; each later pass re-read that cache (stage 9 1,484 s; stages 15 and 16 about 3,300 s each for the wrapper-ratio aggregation over all rows). Fixes: (a) dedupe check with one 64-bit hash per row (`xxhash64(edge_id)` distinct count), full `dropDuplicates` only when duplicates exist; (b) no persist; (c) wrapper-ratio pass reads only rows in mint transactions (broadcast semi-join); (d) no full-width repartition before the write; (e) worker disks 120 GB pd-balanced. Local proof on 10 bronze files (2,675,432 rows, Docker `local[4]`): 129 s, shuffle 28 MB (about 10 bytes/row). The old code shuffled 152 MB for 266,559 rows (about 570 bytes/row) on the 1-file sample.
4. **gold_hops read every silver partition and every column at each hop pass** (ask_twice stage 83: 30.8 GB input for one pass). Fixes for the later runs: block_date partition filter; hop passes read only (ts, from, to); kept (from, to, ts) keys are joined back to full rows once at the end; `spark.sql.shuffle.partitions=96` (the cluster default of 1,000 tasks per small stage added minutes). Local check on the sample: same 20 wallets / 21 edges as before.
5. **prod gold_hops hit a driver OutOfMemoryError at hop 3** (`kept.count()`, Java heap space) after hops 1–2 finished (hop 1: 59 seeds, 2,420 new wallets, 111 s; hop 2: 2,420 frontier, 12 hubs, 16 contracts, 1 labelled pruned, 4,895 new wallets, 361 s). First fix attempt (`spark.driver.memory=8g`, automatic broadcast joins off) failed the same way: the driver died 2.5 min into hop 3 with no traceback (job a8814d63, state ERROR). Cause: the frontier loop re-joins `best`, `nxt` and `kept` each hop, so the logical plan grows with every hop and its analysis exhausts the driver at hop 3. Working fix: write each hop's frontier, flags, kept keys, nxt and best to `gold/_tmp/<run>/` and read them back (cuts the plan). With it prod finished hop 3: 4,998 frontier, 32 hubs, 55 contracts, 6 labelled pruned, 4,943 expanded, 30,569 edge keys, 2,886 new wallets, 246 s.
3. Q4 SQL returned `dwell_min` as DECIMAL, which broke the Python spot check. Cast to DOUBLE.

## Asset prices

`data/labels/prices_daily.csv` from W2 (ETH close per day; USDT/USDC/DAI = 1.0). wstETH, mETH and cmETH are priced as ETH × a fixed ratio measured in silver_transfers from mint transactions in bronze (median of underlying sent / wrapper minted in the same tx), written to `silver/asset_ratios`. Ratios are measured per silver job (per month). January on Dataproc: wstETH = 1.19084 ETH (7,925 mint txs), mETH = 1.05483 ETH (401 mint txs), cmETH = 1.0 mETH = 1.05483 ETH (270 mint txs). Feb and Mar ratios are written to `silver/asset_ratios/months=<m>/`. (The January ratio file was removed when the path changed to per-month; the January values above are from the job's metrics log `infra/dataproc/logs/silver_transfers_20261209T001724.log`.)

## Downloads (`bash infra/dataproc/download_gold.sh`), 19 MB in `data/gold/`

| file | rows / note |
|---|---|
| `hop_edges_bybit.parquet` | 43,472 Bybit gold hop edges (prod, hops 1–3) |
| `hop_edges_all.parquet` | 44,036 hop edges, all incidents |
| `hop_nodes.parquet` | 10,260 (wallet, incident) nodes with hop_min, first_tainted_ts, is_contract, is_hub, is_seed |
| `wallet_features.parquet` | 10,260 rows, memo Section 4 fields (ppr is NULL; W3 fills it) |
| `watchlist.parquet` | 12,787 rows, includes streaming columns seed_category, seed_source |
| `silver_labels.parquet` | 2,950 label rows |
| `hop_nodes_ask_twice.parquet` | 7,213 nodes (7,161 non-seed + 52 seeds) |
| `backtest/` | hop nodes and wallet features for backtest_a, backtest_b; naive_hop_nodes_A |
| `metrics/` | one JSON per Spark job run (rows, wall, tasks, shuffle) |

GCS layout: `bronze/` 25.3 GB, `silver/` 31.3 GB, `gold/` 0.22 GB (`gold/hop_edges|hop_nodes|wallet_features/run=<run>/`, `gold/watchlist/`, `gold/population_passthrough/`, `gold/q4_wallets/`, `gold/q4_spotcheck/`, `gold/metrics/`, `gold/_tmp/`).

## Open items

- Backtest B has no naive comparison (naive run for Phemex not executed).
- `ppr` in wallet_features is NULL; the risk score is the rule-based batch score above.
- Re-run commands, in order: `create_cluster.sh`; upload code; `submit.sh silver_transfers.py --months 2025-0{1,2,3}` (one job each); `submit.sh silver_addresses.py`; `run_gold.sh ask q3 prod bta btb fprod fbta fbtb wl jan naive`; `delete_cluster.sh`; `download_gold.sh`; `duckdb -c ".read queries/q9_backtest.sql"`.
