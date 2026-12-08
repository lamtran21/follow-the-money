# W5 Serve: MongoDB collections, Atlas Search, MQL queries, dashboard

Run date 2026-12-08. Local container `ftm-atlas` (`mongodb/mongodb-atlas-local:latest`, MongoDB 9.0.8 with mongot) on port 27017, database `aml`. The same code runs on Atlas M0 once `MONGODB_URI_WRITER` and `MONGODB_URI_READER` in `.env` point there. Both were empty, so W5 set them to `mongodb://localhost:27017/?directConnection=true`.

## Collections

| collection | docs | data MB | index MB | key | written by |
|---|---|---|---|---|---|
| `wallet_profiles` | 7,671 | 8.90 | 2.65 | `_id` = address | W5 (`load_mongo.py`) |
| `edges_bybit` | 12,394 | 5.19 | 5.82 | `_id` = edge_id | W5 (`load_mongo.py`) |
| `alerts` | 1,279 at report time (437 live from W4, 842 W5 test) | 1.19 | 0.91 | unique (tx_hash, address, alert_type) | W4 stream; W5 test alerts |
| `explanations` | 12 placeholders | 0.01 | 0.11 | `_id` = alert key | W6; W5 placeholders |
| **total** | | | | | **27.4 MB of the 300 MB cap** |

Total = data size (or storage size if larger) plus indexes, from `collStats`. `load_mongo.py` prints this table on each run.

- **wallet_profiles.** One doc per watchlist wallet (7,671). All 52 Bybit seeds are in the watchlist, so the union adds no extra docs. 71 docs are listed seeds and 52 carry `is_bybit_seed`.
  - Fields: `features` (risk_score, hop, ppr, ETH-eq in/out, out_in, dwell_min, counts, first/last timestamps, plus `features.graph` from W3's `data/gold/graph_scores.parquet` for the 1,000 wallets in that file), `incidents` array, up to 3 `top_paths`, top 3 `top_destinations` and `profile_text`.
  - `top_paths` are seed → wallet paths over aggregated pairs and respect time order. The source is Parquet. `--paths` takes Neo4j paths when W3 exports them.
  - `top_destinations`: 100 wallets sent to `0xd37b…7146`, which carries the public explorer label "THORChain router" (F18, unverified).
  - `behaviour`: sink 5,160, pass_through 2,031 (out/in 0.95–1.05 and dwell ≤ 60 min), other 232, fan_out 121, listed_seed 71, contract 56.
- **edges_bybit.** One doc per kept Bybit-lineage transfer in `data/parquet/subgraph_edges.parquet`. Fields: from, to, hop, ts, eth_eq, asset, amount. Stablecoins use $2,500/ETH, the same as `score_graph.py`. The Parquet has no trace or log index, so edge_id = `tx_hash:n` with n numbered by (source_table, from, to, asset, amount) within the tx. All 12,394 ids are distinct. Gold `hop_edges` with an `edge_id` column replaces this through `--edges`.
- **alerts.** Indexes:
  - `uniq_tx_address_type`, unique on (tx_hash, address, alert_type). It has the same name as in `spark_score_stream.py`, so W4 and W5 can each create it first.
  - `event_time`
  - `type_time` (alert_type, event_time)
  - `address`
  - `ttl_written_at_14d`: TTL of 14 days on `written_at`, the wall-clock first-write time that W4's sink sets. A replay's event_time is from 2025, so a TTL on event_time would delete replayed alerts at once.
- **Validation.** Each collection has a `$jsonSchema` validator, with validationLevel moderate and validationAction error.
  - wallet_profiles: address pattern, risk 0–1, hop 0–3, behaviour enum, top_paths ≤ 3.
  - edges_bybit: hex patterns, hop 1–3, ts date, eth_eq ≥ 0.
  - alerts: requires tx_hash, address, alert_type in {LIST_HIT, GRAPH_HIT, PASS_THROUGH} and event_time as a date.
  - explanations: requires _id, address, narrative and model.
  - W4's live alerts pass the alerts validator.
- **explanations.** 12 docs with `placeholder: true` and model `template (placeholder, W5)`. The narratives are built only from `wallet_profiles` numbers. 6 of them name the THORChain router. Fields W6 should fill for search and facets: `address`, `alert_type`, `category`, `behaviour`, `hop` (int), `incident_id`, `narrative`, `model`, `validation`, `alert` {tx_hash, source, event_time}. `load_mongo.py` leaves explanations alone once any doc without `placeholder: true` exists. To clear the placeholders, run `db.explanations.deleteMany({placeholder: true})`.

## Atlas Search indexes (`src/serve/atlas_indexes.py`)

- `explanations.explanations_search`: `narrative` as lucene.english text. `category`, `behaviour` and `alert_type` as string + token, `hop` as number. `address`, `alert.*` and `destinations` are also indexed. Queryable after 6 s.
- `wallet_profiles.profiles_search`: `profile_text` and `top_destinations.label` as text. `behaviour`, `features.seed_category` and `features.hop` support facets. Queryable after 0–2 s.

## Queries (results in `queries/results/`)

| query | result | check | runtime |
|---|---|---|---|
| Q6 `q6_alert_windows.js` on W4 live alerts | 4 five-minute windows, 384 alerts (GRAPH_HIT and PASS_THROUGH) | MQL and DuckDB over `data/stream/v2/gold/alerts` give identical (type, window, count) rows, 0 differ. **PASS** | 7 ms |
| Q6 on W5 batch replay, Feb 21 14:00 – Feb 23 00:00 | 119 windows, 842 alerts (796 GRAPH_HIT, 46 LIST_HIT). Busiest window: Feb 22 15:30 UTC, 34 GRAPH_HIT | MQL and DuckDB over `data/serve/alerts_batch_replay.parquet` match exactly. All 842 alerts have a profile through `$lookup`. **PASS** | 11–16 ms |
| Q7 `q7_atlas_search.js` | 6 hits for THORChain or bridge at hop 1. Facets: category hack_proceeds 6; behaviour pass_through 3, fan_out 2, other 1; hop 1 = 6 | Every hit's narrative contains the term. Each facet sums to count.total = 6 = the `$regex` count. **PASS** (all 6 hits are placeholders) | 110 ms |
| Q10 `q10_graphlookup_ask_twice.js` | **7,161 = 2,372 hop 1 + 4,789 hop 2** | Equals F10 (BigQuery, DuckDB). **PASS** | 1.9 s |
| Q10 contrast: same pipeline over all 17,447 raw Bybit-lineage edges | 7,703 = 2,372 + 5,331 | 542 more wallets. These come from edges that break time order or leave pruned nodes | 2.6 s |

Notes:
- Q6 compares only alerts first written more than 60 s before the run, on both sides. W4's sink writes Mongo before Parquet in each micro-batch, and one run without the cutoff caught an in-flight batch: 399 in Mongo vs 389 in Parquet.
- PASS_THROUGH alerts have no wallet_profiles doc (0 of 56). Those wallets are unlisted by definition.
- Q10 and time order: `$graphLookup` follows every edge and ignores time. `edges_bybit` holds only the kept edges. A DuckDB check found 0 of the 7,919 hop-2 edges dated before their sender's first inflow from a seed, and 0 leaving a contract, a hub or a seed. So the traversal over kept edges gives the time-respecting answer.

## Dashboard (`src/serve/app/`)

Pages:
- **Live feed.** Alerts from Mongo with source and type filters, plus a toggle for the W5 test alerts. Counters: alerts, written in the last hour, wallets alerted, latency p50/p95 (live source, written_at − event_time) and ingest-to-write p50/p95. 5-minute window chart by type, which runs the Q6 pipeline. Latest 200 alerts. Auto-refreshes every 5, 10 or 30 s (`st.fragment`).
- **Incident replay.** A slider over hours since the exploit sets the wallets reached by hop. Cumulative fan-out curve from `data/eda/fanout_first_arrival.csv`, milestones table and kept transfers per day.
- **Graph.** Top 25 conduits from `wallet_profiles` (CSV fallback). Interactive pyvis network of the paths from the Bybit seeds to a chosen address and its outflows. Paths come from Neo4j `ftm-neo4j` when NEO4J_* is reachable (it was) and from the Parquet subgraph otherwise. The profile document is shown too.
- **Ask the analyst.** Chat that calls `src.ai.agent.ask`. Shows the answer, the model and each tool call. Import or runtime errors appear as a warning. With Ollama down it showed "AI step unavailable … Failed to connect to Ollama" and 0 tool calls, with no exception.
- **Validation.** Pass/fail table built from every `queries/results/*.json` that has `checks.pass`. Renders `docs/ai_validation.md` when present and has a viewer for every result file.

Smoke test:
- `streamlit run` on port 8501: `/_stcore/health` 200, `/` 200, `/graph` 200, no errors in the server log.
- Headless `streamlit.testing.AppTest` run of all 5 pages: 0 exceptions on each, and the Ask page also handled a submitted question.
- `docker build -f src/serve/app/Dockerfile -t ftm-dashboard:local .` succeeded: 3.8 MB build context, 245 MB image. The container on port 8502 → 8080, reading Mongo through host.docker.internal, answered `/_stcore/health` 200 and `/` 200.

## How to run

```bash
docker start ftm-atlas || docker run -d --name ftm-atlas -p 27017:27017 mongodb/mongodb-atlas-local:latest
pip install -r src/serve/app/requirements.txt
python src/serve/load_mongo.py          # collections, validators, indexes, profiles, edges, placeholders, sizes
python src/serve/atlas_indexes.py       # Atlas Search indexes (waits until queryable)
python src/serve/backfill_alerts.py     # optional test alerts (Bybit day 0-1 batch replay); --clear removes them
python src/serve/run_mql_queries.py     # Q6, Q7, Q10 + checks -> queries/results/
streamlit run src/serve/app/app.py      # dashboard on http://localhost:8501
```

With mongosh: `mongosh "mongodb://localhost:27017/aml?directConnection=true" queries/q10_graphlookup_ask_twice.js`. The runner reads the pipelines verbatim from the `.js` files, so both paths execute the same MQL.

Inputs are arguments. `load_mongo.py` takes `--watchlist`, `--edges`, `--seeds`, `--contracts`, `--graph-scores`, `--wallet-features` and `--paths`. The defaults pick `data/gold/*` over `data/parquet/*` when the gold files exist. `--setup-only` creates only the collections and indexes.

Cloud Run: build from the project root with `docker build -f src/serve/app/Dockerfile -t ftm-dashboard .`. The image listens on `$PORT` (8080). Set `MONGODB_URI_READER` (Atlas M0) and NEO4J_* as service variables. `Dockerfile.dockerignore` keeps the build context to src, docs, queries, data/eda and three small Parquet files. The AI page needs W6's dependencies and an Ollama host, and it shows a warning when they are missing.

## Files

`src/serve/mongo_conn.py`, `load_mongo.py`, `atlas_indexes.py`, `backfill_alerts.py`, `run_mql_queries.py`, `src/serve/app/{app.py, dash_data.py, requirements.txt, Dockerfile, Dockerfile.dockerignore, .streamlit/config.toml}`, `queries/q6_alert_windows.js`, `queries/q7_atlas_search.js`, `queries/q10_graphlookup_ask_twice.js`, `queries/results/q6_alert_windows.{json,csv}`, `q7_atlas_search.json`, `q10_graphlookup_ask_twice.json`. Test alert Parquet: `data/serve/alerts_batch_replay.parquet`.
