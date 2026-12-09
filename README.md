# Follow the Money: real-time wallet risk scoring on Ethereum

Exchanges screen deposits against lists of known illicit wallets. Stolen funds reach exchanges through new wallets one or more hops away: the 2025 Bybit theft reached 7,161 wallets within two hops, and 0 of them were on any list.
This pipeline seeds from published lists, expands through 90 days of Ethereum history in Spark, ranks wallets with PageRank in Neo4j, scores every live transfer in seconds, and explains each alert with a local model over the MongoDB MCP server.

Author: Lam Tran. Course: Scalable Data Systems & AI Pipelines, final project.
Demo recording: `[[recording_url]]` | Deck: [`slides/Final_Presentation.pptx`](slides/Final_Presentation.pptx)

![Architecture](docs/architecture.png)

## Layers

| Layer | What it does | Where |
|---|---|---|
| Bronze | Raw rows as extracted, append-only: Ethereum value transfers, contracts, labels, prices, every stream message | `gs://<bucket>/bronze/`, Kafka topics `eth.transfers`, `eth.transfers.replay` |
| Silver | Dedupe on `edge_id`, drop dust, add ETH-equivalent and USD, tag contracts, effective-dated labels | `gs://<bucket>/silver/` |
| Gold | Time-respecting hop edges, wallet features, PageRank risk, watchlist, alerts, explanations, backtests | `gs://<bucket>/gold/`, Neo4j Aura, MongoDB Atlas `aml.*` |

Grain and keys for every table: [`docs/data_model.md`](docs/data_model.md). Sizes, dates, fields and rights for every source: [`docs/data_sources.md`](docs/data_sources.md).

## Tools, one job each

| Tool | Job | Runs on |
|---|---|---|
| BigQuery | Scan Ethereum history in place and export bronze once | `bigquery-public-data.crypto_ethereum` |
| Cloud Storage + Parquet | Hold bronze, silver, gold, checkpoints and the stream archive | `gs://<bucket>/` |
| Spark on Dataproc | Batch: clean, expand hops, build features. Streaming: score live transfers | Cluster `ftm-spark`, 12 vCPU |
| Redpanda (Kafka) | Buffer live and replayed transfers | VM `ftm-kafka`, 2 vCPU |
| Alchemy | Supply live Ethereum blocks | Listener on `ftm-kafka` |
| Neo4j Aura + Graph Analytics | Store the wallet graph; PageRank, paths, Cypher checks | AuraDB Free |
| MongoDB Atlas | Serve alerts, profiles and explanations by key; Atlas Search | Atlas M0 |
| Ollama + MongoDB MCP | Explain each alert from stored facts, read-only | Local, `qwen2.5:7b` |
| Cloud Run + Streamlit | Show live alerts, graph findings and results | Service `ftm-dashboard` |
| DuckDB | Local checks and the backtest over gold Parquet | Laptop and dashboard container |

## Run it

```bash
cp .env.example .env      # fill in the keys: GCP project, Atlas URIs, Neo4j Aura, Alchemy URLs
bash infra/run_all.sh     # steps 00-90 in order; resume with --from <step>
```

Expected runtime `[[run_all_runtime]]`, expected cost `[[total_cost_usd]]` USD on the GCP trial credit. Tear down with `bash infra/down.sh`.

## Queries

Each file has a header with the question, the store, how the result is checked, and its cost or runtime. Results are in [`queries/results/`](queries/results/).

| # | File | Store | Question | Check |
|---|---|---|---|---|
| Q1 | [`q1_bronze_export.sql`](queries/q1_bronze_export.sql) | BigQuery | Export value-bearing ETH and 8-token transfers, one month per job | Dry-run bytes equal billed bytes; GCS row count equals query row count |
| Q2 | [`q2_first_funded_dwell.sql`](queries/q2_first_funded_dwell.sql) | BigQuery | First inflow, first outflow, dwell and out/in per wallet | Matches F16: median 0.08 h, 91.7% in 95-105% |
| Q3 | [`q3_hop_expansion.py`](queries/q3_hop_expansion.py) | Spark SQL | Time-respecting hops 1-3 with hub and contract pruning | Bybit window, hop <= 2 returns 7,161 |
| Q4 | [`q4_passthrough_base_rate.sql`](queries/q4_passthrough_base_rate.sql) | Spark SQL | Share of all wallets with the pass-through signature | 10 random wallets checked against silver rows |
| Q5 | [`q5_pagerank_paths.cypher`](queries/q5_pagerank_paths.cypher) | Neo4j | Personalized PageRank, shortest paths, 2-hop count | Top-20 overlap with the NetworkX stand-in; path edges exist in gold |
| Q6 | [`q6_alert_windows.js`](queries/q6_alert_windows.js) | Atlas MQL | Alerts per 5-minute window, rolling counts, `$lookup` | Equals the DuckDB count over `gold/alerts` |
| Q7 | [`q7_atlas_search.js`](queries/q7_atlas_search.js) | Atlas Search | Explanations that mention THORChain or bridges, faceted | Every hit contains the term; facets sum to hits |
| Q8 | [`q8_stream_passthrough.py`](queries/q8_stream_passthrough.py) | Spark Structured Streaming | Live pass-through: stream-stream join with watermarks | Replay of Feb 21-28 equals the batch join in DuckDB |
| Q9 | [`q9_backtest.sql`](queries/q9_backtest.sql) | DuckDB | Recall, lead time and precision@k for backtests A and B | 5 FBI wallets hand-checked in raw BigQuery rows |
| Q10 | [`q10_graphlookup_ask_twice.js`](queries/q10_graphlookup_ask_twice.js) | Atlas MQL | `$graphLookup` 2-hop count from the Bybit seeds | Returns 7,161 |

## Results

| # | Finding | Number |
|---|---|---|
| C1 | Seeded with the exploiter alone, the graph flags FBI-listed wallets before the FBI list | `[[fbi_hop1]]` of 51 at hop 1, median `[[lead_days]]` days early |
| C2 | Frozen settings work on a second incident (Phemex) | recall `[[phemex_recall]]`% |
| C3 | The analyst queue stays small | `[[queue_day]]` wallets a day at risk >= 0.9, `[[queue_cut_x]]`x smaller than flag-all-downstream |
| C4 | The pass-through signature is rare in normal traffic | 91.7% of Bybit hop-1 wallets; `[[pop_sig_pct]]`% of all wallets |
| C5 | Live scoring runs in seconds in the cloud | p50 `[[p50_s]]` s, p95 `[[p95_s]]` s, `[[uptime_h]]` h uptime |
| AI | Local model explanations are checked fact by fact | `[[ai_clean_pct]]`% of `[[ai_n]]` with zero errors; `[[ai_wrong]]` of `[[ai_cited]]` cited numbers outside the facts |
| Check | Five methods agree on the 2-hop count | BigQuery 7,161; DuckDB 7,161; Spark `[[q3_count]]`; Cypher 7,161; MQL 7,161 |
| Base | List-only screening | 0 of 7,161 downstream wallets |

Full log of findings: [`findings.md`](findings.md).

## Repo map

```
README.md            this file
.env.example         every variable name, no values
infra/               run_all.sh, 00_setup.sh, down.sh, vm/docker-compose.yml, replay_bybit.sh
src/bronze/          export_bigquery.py, pull_labels.py, pull_prices.py
src/silver/          silver_transfers.py, silver_addresses.py, silver_labels.py
src/gold/            gold_hops.py, gold_features.py, watchlist.py
src/graph/           load_neo4j.py, pagerank_gds.py, score_graph.py
src/streaming/       live_listener.py, replay_producer.py, spark_score_stream.py
src/serve/           load_mongo.py, app/ (Streamlit + Dockerfile)
src/ai/              agent.py, explain_alerts.py, validate.py
src/eda/             EDA scripts
queries/             Q1-Q10 and results/
skills/              skills.md, aml-alert-triage/, ask-it-twice/, mcp/
docs/                architecture, data_sources, data_model, ai_validation, recording_script, agent_instructions
figures/  slides/    charts, deck generator (slides/build/build_final.js) and final deck
findings.md  plan.md
```

## How the agents were controlled

The pipeline was built by Claude Code agents working in parallel, one owner per folder. The rulebook each agent received is [`docs/agent_instructions.md`](docs/agent_instructions.md): file ownership, a spending rule (only two agents could run billed Google Cloud work, every BigQuery query dry-run and capped), secrets from `.env`, no invented data, and a header plus saved result for every query. The plan they executed is [`docs/advisor_memo.md`](docs/advisor_memo.md). Each agent reported numbers in `docs/results/`, and the lead agent merged them into `findings.md`. Reusable procedures for the AI step live in [`skills/`](skills/): `skills/skills.md` indexes them.

## Demo

Recording: `[[recording_url]]`. Script with commands and timings: [`docs/recording_script.md`](docs/recording_script.md).
Rebuild the deck after filling numbers: `node slides/build/build_final.js` (numbers in `slides/build/final_numbers.json`).
