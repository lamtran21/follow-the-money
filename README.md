# Follow the Money: wallet risk scoring on Ethereum

Exchanges screen deposits against lists of known illicit wallets. Stolen funds reach exchanges through new wallets one or more hops away. In the 2025 Bybit theft, the money reached 7,161 wallets within two hops of the exploiter and the 51 wallets the FBI later listed, and 0 of those 7,161 were on any list when the money arrived.

This pipeline seeds from published lists, expands through 90 days of Ethereum history in Spark on Dataproc, ranks wallets in Neo4j, scores each new transfer in Spark Structured Streaming, and explains each alert with a local model over the MongoDB MCP server.

Author: Lam Tran. Course: Scalable Data Systems & AI Pipelines, final project.
Deck: [`slides/Final_Presentation_Lean.pptx`](slides/Final_Presentation_Lean.pptx) | Talk and demo script: [`docs/recording_script.md`](docs/recording_script.md) | Recording: added after the talk

![Architecture](docs/architecture.png)

## Data

The data is not in the repo or the submission zip. Every source is public, and the scripts in `src/bronze/` rebuild it.

| Data | Source | Pulled by |
|---|---|---|
| Ethereum history, Jan-Mar 2025 | BigQuery `bigquery-public-data.crypto_ethereum` (`transactions`, `traces`, `token_transfers`, `contracts`) | `src/bronze/export_bigquery.py` |
| FBI Bybit wallets | FBI IC3 PSA, 26 Feb 2025 (ic3.gov/PSA/2025/PSA250226) | `src/bronze/pull_labels.py` |
| Sanctioned wallets with list dates | OFAC SDN list, through the git history of a public GitHub mirror | `src/bronze/pull_labels.py` |
| Scam wallets | ScamSniffer scam-database on GitHub | `src/bronze/pull_labels.py` |
| Daily prices | Binance public market-data API | `src/bronze/pull_prices.py` |
| Live blocks | Public Ethereum node (ethereum-rpc.publicnode.com) | `src/streaming/live_listener.py` |

Outputs land in `data/` locally and in `gs://<bucket>/` on Google Cloud. Keys and connection strings go in `.env` (see `.env.example`), which is never committed.

## What ran where

| Part | Where it ran | Evidence |
|---|---|---|
| BigQuery export to bronze | Google Cloud, 206.6 GB billed once | `data/bq_cost_log.csv`, `docs/results/w1_batch.md` |
| Silver and gold Spark jobs | Dataproc cluster `ftm-spark`, 12 vCPU | `infra/dataproc/logs_*.txt`, `data/gold/metrics/` |
| Graph | Neo4j Aura (10,610 nodes, 29,258 relationships) and a local Neo4j container | `docs/results/w3_graph.md` |
| Wallet profiles | MongoDB Atlas M0 and the local `ftm-atlas` container | `docs/results/w5_serve.md` |
| Stream | Local Docker: Redpanda and Spark Structured Streaming on live mainnet blocks from a public node | `docs/results/w4_streaming.md` |
| AI explanations | Local Ollama, `qwen2.5:3b`, over the MongoDB MCP server | `docs/ai_validation.md`, `docs/results/w6_ai.md` |
| Dashboard | Local Streamlit | `src/serve/app/` |

The cloud stream scripts (`infra/stream_up.sh`, `infra/stream_down.sh`) and the Cloud Run Dockerfile are written and checked with `bash -n` and `docker build`. They have not been run.

## Layers

| Layer | What it does | Where |
|---|---|---|
| Bronze | Raw rows as extracted, append-only: 154.4M value transfers, 110.0M contract addresses, labels, prices, every stream message | `gs://ftm-aml-2ca76245/bronze/` (25.3 GB Parquet), Kafka topics `eth.transfers`, `eth.transfers.replay` |
| Silver | Dedupe on `edge_id`, drop dust, add ETH-equivalent, tag contracts, date the labels | `gs://ftm-aml-2ca76245/silver/` (31.3 GB) |
| Gold | Time-respecting hop edges, wallet features, risk scores, watchlist, alerts, explanations, backtests | `gs://ftm-aml-2ca76245/gold/`, Neo4j, MongoDB `aml.*` |

Grain and keys for every table: [`docs/data_model.md`](docs/data_model.md). Sizes, dates, fields, access and rights for every source: [`docs/data_sources.md`](docs/data_sources.md).

## Tools, one job each

| Tool | Job | Why it fits |
|---|---|---|
| BigQuery | Scan Ethereum history in place and export bronze once | The public dataset lives there; one export keeps later hops free |
| Cloud Storage + Parquet | Hold bronze, silver and gold | Columnar files that Spark and DuckDB both scan |
| Spark on Dataproc | Clean, expand hops, build features | 154.4M rows and a 29.2 GB shuffle are past one laptop |
| Redpanda (Kafka API) | Buffer live and replayed transfers | Replayable log between the feed and the scorer |
| Spark Structured Streaming | Join each transfer to the watchlist; pass-through rule | Watermarked stream-stream join, same engine as batch |
| Neo4j | Store the wallet graph; PageRank, paths, Cypher checks | Paths and graph algorithms |
| MongoDB (Atlas and local) | Serve profiles, alerts and explanations by key; Atlas Search | One document per wallet or alert, text search |
| DuckDB | Backtests and checks over gold Parquet | Fast column scans on a laptop |
| Ollama + MongoDB MCP | Explain each alert from stored facts, read-only | The model reads facts through a read-only tool |
| Streamlit | Live alerts, incident replay, graph, analyst chat, validation | One app over all three stores |

## Run it

Copy `.env.example` to `.env` and fill in the values: `GCP_PROJECT`, `GCS_BUCKET`, `MONGODB_URI_WRITER`, `MONGODB_URI_READER`, the Neo4j settings, and `ETH_WS_URL` / `ETH_HTTP_URL` (the keyless `wss://ethereum-rpc.publicnode.com` works). Run from the project root in Git Bash.

**1. Bronze (BigQuery, billed).** Every query is dry-run first and capped.

```bash
python src/bronze/export_bigquery.py      # Q1, one month per job, Parquet to gs://<bucket>/bronze/
python src/bronze/pull_labels.py          # FBI, OFAC, ScamSniffer, incident seeds, exits
python src/bronze/pull_prices.py          # Binance daily ETHUSDT closes
```

**2. Silver and gold (Dataproc).**

```bash
bash infra/dataproc/create_cluster.sh
bash infra/dataproc/upload_inputs.sh
bash infra/dataproc/submit.sh silver_transfers.py --months 2025-01   # repeat for 2025-02, 2025-03
bash infra/dataproc/submit.sh silver_addresses.py
bash infra/dataproc/run_gold.sh           # hops, ask-it-twice, backtests, features, watchlist
bash infra/dataproc/download_gold.sh
bash infra/dataproc/delete_cluster.sh     # stop paying
```

**3. Graph and serving.**

```bash
python src/graph/load_neo4j.py && python src/graph/pagerank_gds.py
docker start ftm-atlas || docker run -d --name ftm-atlas -p 27017:27017 mongodb/mongodb-atlas-local:latest
python src/serve/load_mongo.py && python src/serve/atlas_indexes.py
python src/serve/run_mql_queries.py       # Q6, Q7, Q10 with checks -> queries/results/
```

**4. Stream (local Docker).** Full steps in [`src/streaming/README.md`](src/streaming/README.md).

```bash
cd src/streaming && docker compose up -d && cd ../..        # Redpanda on localhost:19092
# start the Spark job: src/streaming/README.md step 2
LOCAL=1 bash infra/replay_bybit.sh                          # Bybit day 0 replay, rebased to now
```

**5. Demo, one command.** Start Docker Desktop and Ollama first.

```bash
bash infra/demo_up.sh      # containers, Spark stream job on live mainnet, live listener, Streamlit
bash infra/demo_down.sh    # stop it
```

The Live feed then shows live mainnet alerts only. The Incident replay page plays the Bybit theft forward on its own.

**6. AI step and dashboard, by hand.**

```bash
python src/ai/explain_alerts.py && python src/ai/validate.py
streamlit run src/serve/app/app.py        # http://localhost:8501
```

Cloud cost: about $4 of Dataproc time (5.8 cluster-hours at list price, an estimate). BigQuery stayed inside the 1 TiB monthly free tier.

## Queries

Each file has a header with the question, the store, how the result is checked, and its cost or runtime. Results are in [`queries/results/`](queries/results/).

| # | File | Store | Question | Check | Cost |
|---|---|---|---|---|---|
| Q1 | [`q1_bronze_export.sql`](queries/q1_bronze_export.sql) | BigQuery | Export value-bearing ETH and 8-token transfers, one month per job | GCS row count equals query row count | 60-79 GB billed per month |
| Q2 | [`q2_first_funded_dwell.sql`](queries/q2_first_funded_dwell.sql) | BigQuery | First inflow, first outflow, dwell and out/in per wallet | Matches F16: median 4.8 min, 91.7% forward 95-105% (any dwell; C4 adds dwell <= 30 min, so 88.9%) | 13.6 GB, 4.1 s |
| Q3 | [`q3_hop_expansion.py`](queries/q3_hop_expansion.py) | Spark SQL | Time-respecting hops 1-3 with hub and contract pruning | Hop <= 2 returns 7,161 | 308 s on 12 vCPU |
| Q4 | [`q4_passthrough_base_rate.sql`](queries/q4_passthrough_base_rate.sql) | Spark SQL | Share of all wallets with the pass-through signature | 10 random wallets checked against silver rows | 993 s, inside the features job |
| Q5 | [`q5_pagerank_paths.cypher`](queries/q5_pagerank_paths.cypher) | Neo4j | Personalized PageRank, shortest paths, 2-hop count | 2-hop count 7,161; top-20 overlap 20/20 | 0.3 s on Aura |
| Q6 | [`q6_alert_windows.js`](queries/q6_alert_windows.js) | MongoDB MQL | Alerts per 5-minute window, rolling counts, `$lookup` | Equals the DuckDB count over `gold/alerts` | 7 ms |
| Q7 | [`q7_atlas_search.js`](queries/q7_atlas_search.js) | Atlas Search | Explanations that mention THORChain or bridges, faceted | Every hit contains the term; facets sum to hits | 0.5 s |
| Q8 | [`q8_stream_passthrough.py`](queries/q8_stream_passthrough.py) | Spark Structured Streaming | Live pass-through: stream-stream join with watermarks | Replay equals the batch join in DuckDB: 2,000 alerts, 0 differ | 0.43 s DuckDB side |
| Q9 | [`q9_backtest.sql`](queries/q9_backtest.sql) | DuckDB | Recall, lead time and precision@k for backtests A and B | 5 FBI wallets hand-checked in raw BigQuery rows | seconds, local |
| Q10 | [`q10_graphlookup_ask_twice.js`](queries/q10_graphlookup_ask_twice.js) | MongoDB MQL | `$graphLookup` 2-hop count from the 52 Bybit seeds | Returns 7,161; raw unpruned edges give 7,703 | 1.6 s on Atlas |

## Results

| # | Finding | Number |
|---|---|---|
| C1 | Seeded with the exploiter alone, the graph flags FBI-listed wallets before the FBI list | 42 of 51 at hop 1, all 51 within 3 hops, median 4.3 days early |
| C2 | Settings frozen from Bybit work on a second incident (Phemex, Jan 23 2025) | 4 of 4 laundering wallets, median 12 h before the published list |
| C3 | Ranking by tainted ETH keeps the analyst queue small | Top 100 hold all 51 FBI wallets; flagging everyone downstream means 3,463 wallets, 35x more |
| C4 | Laundering wallets pass money on fast | 88.9% of Bybit hop-1 wallets forward 95-105% within 30 min; 47.0% of all 2.3M wallets with 1+ ETH, a 1.9x lift |
| C5 | Live scoring runs in seconds (local run, live mainnet) | p50 2.66 s, p95 9.44 s from Kafka ingest to a stored alert |
| Check | The stream loses and doubles nothing | 15,036 alerts in MongoDB = 15,036 in the Parquet archive on the Bybit replay |
| AI | Local model explanations are checked fact by fact | 0 of 441 cited numbers wrong; 99 of 100 explanations with zero errors |
| Ask it twice | Five engines agree on the 2-hop count | BigQuery, DuckDB, Spark SQL, Cypher and MQL all return 7,161 |
| Base | List-only screening | 0 of 7,161 downstream wallets before Feb 26 |

Ranking by the frozen PageRank risk score gave precision@51 of 0 in backtest A. The queue result comes from ranking by tainted ETH. Full log of findings: [`findings.md`](findings.md).

## Repo map

```
README.md            this file
.env.example         every variable name, no values
infra/               dataproc/ (cluster, submit, gold jobs), vm/ (cloud stream compose), stream_up.sh, stream_down.sh, replay_bybit.sh
src/bronze/          export_bigquery.py, pull_labels.py, pull_prices.py
src/silver/          silver_transfers.py, silver_addresses.py, silver_labels.py
src/gold/            gold_hops.py, gold_features.py, watchlist.py
src/graph/           load_neo4j.py, pagerank_gds.py, score_graph.py, run_cypher_queries.py
src/streaming/       live_listener.py, replay_producer.py, spark_score_stream.py, docker-compose.yml
src/serve/           load_mongo.py, atlas_indexes.py, run_mql_queries.py, app/ (Streamlit + Dockerfile)
src/ai/              agent.py, explain_alerts.py, validate.py, mcp_bridge.py
src/eda/             EDA scripts
queries/             Q1-Q10 and results/
skills/              skills.md, aml-alert-triage/, ask-it-twice/, mcp/
docs/                architecture, data_sources, data_model, ai_validation, recording_script, agent_instructions, results/
figures/  slides/    charts, deck generator (slides/build/build_lean.js) and the deck
findings.md          every number with its source
```

## How the agents were controlled

The pipeline was built by Claude Code agents working in parallel, one owner per folder. The rulebook each agent received is [`docs/agent_instructions.md`](docs/agent_instructions.md): file ownership, a spending rule (only two agents could run billed Google Cloud work, every BigQuery query dry-run and capped), secrets from `.env`, no invented data, and a header plus saved result for every query. The plan they executed is [`docs/advisor_memo.md`](docs/advisor_memo.md). Each agent reported numbers in `docs/results/`, and the lead agent merged them into `findings.md`. Reusable procedures for the AI step live in [`skills/`](skills/), indexed by `skills/skills.md`.

## Deck

Every number in the deck comes from `slides/build/final_numbers.json`. Rebuild with `node slides/build/build_lean.js`.
