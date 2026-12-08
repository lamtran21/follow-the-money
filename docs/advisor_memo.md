# Advisor memo: final build plan for "Follow the Money"

**To:** Lam Tran and the build agent. **Date:** 2026-12-08. **Due:** 2026-12-11.
**Goal:** 196+/200. **Budget:** about 2.5 working days, the GCP trial credit, free tiers everywhere else.

Every decision below has one recommendation. Numbers marked *(est.)* are my estimates. Measure them and replace them in the deck.

---

## 1. Verdict by rubric row

| Row (pts) | Today (est.) | What costs points now | What gets it to 95–100% |
|---|---|---|---|
| 1. Business problem (20) | 18 | "What a good answer changes" has no measured number | Close with three measured numbers: lead time over the FBI list, analyst queue size, precision@k (Section 7) |
| 2. Data sources (20) | 14 | No per-source slide with size, dates, fields. Kept data is 12,943 transfers. Alchemy never ran | One data-sources slide (Section 3 table). Bronze of ~140M transfers. Live Alchemy feed running in the cloud |
| 3. EDA (40) | 34 | EDA covers one 18-day window. No base rate for the pass-through signature. No explicit missing/odd-values table | Rerun population EDA on bronze in Spark. Add the pass-through base rate across all wallets. Add one data-quality table |
| 4. Queries (40) | 29 | Queries sit inside `src/`. No Cypher, MQL, Atlas Search or Spark SQL. Performance shown only as bytes billed | `queries/` folder with 8 named queries, each with its result file, its check and its cost/runtime |
| 5. Architecture (40) | 20 | Nothing runs in the cloud. Neo4j and Atlas are missing. Streaming ran on a laptop. No layers. No one-command run | Section 2 architecture. Bronze/silver/gold with physical paths. `bash infra/run_all.sh` |
| 6. Findings & presentation (40) | 24 | No backtest, no demo, no AI step, no recording | Backtest on the Bybit exploiter seed, a held-out incident, a live demo, Claude over MongoDB MCP with checked output, 11-minute recording |

The two biggest gaps are rows 5 and 6, worth about 36 points together. Build order in Section 9 follows that.

---

## 2. Target architecture (Google Cloud, region us-central1)

### One job per tool

| Tool | Single job | Where it runs | Size and cost |
|---|---|---|---|
| **BigQuery** | Scan Ethereum history in place and export the bronze slice to GCS | Public dataset `bigquery-public-data.crypto_ethereum` | ~240 GB scanned once *(est.)*, inside the December 1 TiB |
| **Cloud Storage + Parquet** | Hold bronze, silver and gold files, Spark checkpoints and the stream archive | `gs://ftm-aml-<project>/` | ~15 GB *(est.)*, under $1 |
| **Spark on Dataproc** | Batch: clean bronze, expand hops, build features. Streaming: score live transfers | Cluster `ftm-spark`: 1 master + 2 workers, n2-standard-4, image 2.2 (Spark 3.5) = 12 vCPU | ~$0.70/h *(est.)*, ~$35 over 2 days |
| **Kafka (Redpanda)** | Buffer live and replayed transfers between the listener and Spark | GCE VM `ftm-kafka`, e2-standard-2 (2 vCPU), Docker, restart=always | ~$0.07/h |
| **Alchemy** | Supply live blocks (newHeads WebSocket + `eth_getBlockByNumber` + `eth_getLogs` for whitelisted tokens) | Listener container on `ftm-kafka` | ~0.7M compute units/day *(est.)*; check the dashboard after 1 h |
| **Neo4j AuraDB Free + Aura Graph Analytics** | Store the wallet graph. Run weighted personalized PageRank, paths and the Cypher ask-it-twice | Aura Free instance | Gold graph capped at 150k nodes / 350k relationships |
| **MongoDB Atlas M0** | Serve alerts, wallet profiles and Claude explanations by key. Atlas Search over explanations. Back the MCP server | Atlas M0, GCP Iowa | Capped at 300 MB of 512 MB |
| **Claude + MongoDB MCP** | Explain each alert from stored facts, with every cited number checked | `src/ai/explain_alerts.py` (batch) and Claude Desktop (demo) | ~$10 |
| **Cloud Run** | Serve the Streamlit dashboard | Service `ftm-dashboard` | Free tier |
| **DuckDB** | Local checks and the backtest over gold Parquet | Laptop and the dashboard container | Free |

Quota check: Dataproc 12 vCPU + Kafka VM 2 vCPU = 14 of the 16-vCPU global quota. Cloud Run does not draw on it. GKE stays off. Dataproc is the scale-out platform, and GKE nodes would compete for the same 16 vCPUs.

**Kafka decision: Redpanda on a GCE VM.** The compose file already works (F22). It runs unattended for days at about $5 total. It needs no new account and no SASL setup in Spark. Spark reaches it over the VPC at `ftm-kafka:9092` on the internal IP. Confluent Cloud adds a sign-up, an expiring trial and auth config for no grading gain.

**Streaming decision: Spark Structured Streaming as a Dataproc job.** Submit `spark_score_stream.py` with `gcloud dataproc jobs submit pyspark --max-failures-per-hour=3`, checkpoints on GCS, Kafka package via `--properties spark.jars.packages=...`. Start it at least 24 hours before recording. The deck then reports uptime, blocks processed and latency from a cloud run.

### Data flow

```
BigQuery crypto_ethereum ──EXPORT DATA──► GCS bronze ──Dataproc batch──► GCS silver ──► GCS gold ──┬─► Neo4j Aura (graph, PageRank)
                                                                                                  ├─► Atlas (wallet_profiles, edges_bybit)
                                                                                                  └─► gold/watchlist.parquet
Alchemy WS/HTTP ─► listener (VM) ─► Redpanda eth.transfers ─┐
GCS bronze replay ─► producer (VM) ─► eth.transfers.replay ─┴─► Dataproc Spark SS (watchlist join + pass-through join)
                                                                 ├─► Atlas aml.alerts ─► Claude via MongoDB MCP ─► aml.explanations
                                                                 └─► GCS bronze/stream_archive + gold/alerts
Streamlit (Cloud Run) reads Atlas, Neo4j and gold Parquet.
```

### Layers

| Layer | What it does | Physical location |
|---|---|---|
| **Bronze** (raw, append-only) | Exact copy of extracted rows. No business rules beyond the value-bearing and token-whitelist filters needed to keep cost sane | `gs://…/bronze/eth_value_edges/month=2025-0{1,2,3}/*.parquet`; `bronze/contracts/`; `bronze/labels/{fbi,ofac,scamsniffer,incidents}/` (raw files as pulled, with pull date); `bronze/prices/coingecko_daily.json`; `bronze/stream_archive/dt=…/` (every Kafka message Spark read); Kafka topics `eth.transfers`, `eth.transfers.replay` |
| **Silver** (clean, conformed) | Dedupe on `edge_id`. Drop dust (< 1e-9 ETH) and zero values. Normalize amounts. Add ETH-equivalent and USD from daily prices. Tag contracts. Build effective-dated labels with incident IDs. Compute per-address degree stats | `gs://…/silver/transfers/block_date=…/`, `silver/addresses/`, `silver/labels/`, `silver/prices_daily/` |
| **Gold** (analysis-ready) | Time-respecting hop edges per incident with hub and contract pruning. Wallet features (dwell, out/in, taint). PageRank risk. Watchlist. Alerts. Explanations | `gs://…/gold/hop_edges/`, `gold/wallet_features/`, `gold/watchlist/`, `gold/alerts/`, `gold/backtest/`; Neo4j Aura; Atlas `aml.*`; BigQuery dataset `aml_gold` as external tables over the gold Parquet (free to define, cheap to query) |

---

## 3. Scale target

**Window:** 2025-01-01 to 2025-04-01 (90 days, 5× today). It contains three incidents. One extraction serves all of them.

**Seed set (four sources become six):**

| Incident / list | Date | Role | Addresses |
|---|---|---|---|
| Bybit (Lazarus/TraderTraitor) | 2025-02-21 | Tuning incident and backtest A | 1 exploiter (F5) + 51 FBI |
| Phemex hot-wallet hack | 2025-01-23 | Held-out incident B | Collect from the victim's post-mortem and Etherscan "Phemex Hacker"/"Exploiter" labels |
| Infini (stablecoin neobank) | 2025-02-24 | Second held-out trace, qualitative | Same method |
| OFAC SDN ETH | pulled 2026-11-15 | Live screening | 123 |
| ScamSniffer | re-pull on Dec 9 | Live screening (it is updated daily, so live list hits are likely) | ~2,500+ |
| Exits (THORChain router, bridges, Tornado Cash, major exchange hot wallets) | public explorer labels | Terminal-node labels, named exits | ~50, hand-built table with a source URL per row |

Rule for every new incident address: keep it only after an on-chain check in the pattern of `verify_exploiter.sql` (a large outflow from the victim wallet at the reported time). Time-box label collection to 60 minutes per incident. Do not invent addresses.

**Bronze size and cost, from F2 (18-day costs scaled per day):**

| Table | Columns | GB/day | 90 days | Rows (est.) |
|---|---|---|---|---|
| traces (value > 0, status = 1, call/create/suicide) | from, to, value, ts, block_number, transaction_hash, trace_address, trace_type, call_type, status | ~2.0 | ~180 GB | ~75M |
| token_transfers (8 whitelisted tokens) | token, from, to, value, tx hash, log_index, ts, block_number | 0.57 | ~52 GB | ~65M |
| contracts (address only) | address, block_timestamp | one pass | ~5 GB | ~70M addresses |
| **Total** | | | **~240 GB** | **~140M transfers** |

Add ~60 GB for checks and population EDA reruns. Plan for 300 GB billed and set `maximum_bytes_billed = 100 GB` per job. The cost log shows all 127 GB were billed on 2026-11-15, so the free tier for December should be a fresh 1 TiB. Confirm that in Billing → Reports before the first export. Run one `EXPORT DATA … FORMAT PARQUET` per month and dry-run each first. Extraction scans BigQuery once. Every hop after that runs in Spark at no BigQuery cost. The November hop design paid 41 + 41 + 26 GB for each 18-day window.

**How Spark processes bronze (the honest scale story):**
1. `silver_transfers.py`: read 140M rows from GCS, dedupe on `edge_id`, join daily prices (broadcast), write partitioned by `block_date`.
2. `silver_addresses.py`: group 140M edges by address for out-degree, in-degree, distinct receivers, first and last seen. This is a full shuffle over ~30M addresses *(est.)*.
3. `gold_hops.py`: iterative frontier expansion, hop 1 to 3. Frontier (address, incident_id, first_tainted_ts) is broadcast and joined to silver transfers on `from_address` with `ts >= first_tainted_ts`. Hubs (> 500 distinct receivers) and contracts stay terminal. Each hop is one pass over silver.
4. `gold_features.py`: window functions per address (first inflow, first outflow, dwell, out/in, peel-chain steps) over the full silver table. This also gives the population base rate of the pass-through signature.

Report for each job: input rows, shuffle bytes, task count and wall time from the Spark UI. Run `gold_hops.py` on January alone and then on all 90 days to show runtime growth. State it plainly in the deck: bronze is about 10 GB of Parquet; the address-level window and the 3-hop join over 140M rows need more memory than a 16 GB laptop; the same code runs on the full 2015–2025 history by adding workers.

**Neo4j cap:** load gold hop edges aggregated to (from, to, incident). If hop 3 pushes past 150k nodes, load hop 3 only for wallets with ≥ 1 ETH-eq of taint.

---

## 4. Data model

| Object | Grain | Key | Main fields |
|---|---|---|---|
| `silver/transfers` | one value transfer | `edge_id` = tx_hash + ':' + (trace_address or 'log' + log_index) | ts, block_number, from, to, asset, symbol, amount, eth_eq, usd, source_table, block_date |
| `silver/addresses` | one address in the window | address | is_contract, out_deg, in_deg, n_receivers, first_seen, last_seen, eth_eq_in, eth_eq_out |
| `silver/labels` | one address per source | (address, source) | category, incident_id, published_at, effective_from, effective_to, source_url |
| `silver/prices_daily` | one asset per day | (date, symbol) | usd |
| `gold/hop_edges` | one transfer kept in an expansion | (edge_id, incident_id) | hop, first_tainted_ts of sender, from, to, eth_eq |
| `gold/wallet_features` | one wallet per incident | (address, incident_id) | hop_min, first_tainted_ts, dwell_min, out_in, taint_eth_eq, ppr, risk_score, is_listed |
| `gold/watchlist` | one wallet | address | risk_score (max over incidents), hop, category, incident_id, watchlist_version |
| Neo4j `(:Wallet)` | one wallet | address (unique constraint) | is_contract, hop_min, risk, ppr; extra labels `:Seed`, `:Exit` |
| Neo4j `(:Incident)` | one incident | id | name, date |
| Neo4j `[:SENT]` | one (from, to, incident) pair | (from, to, incident) | eth_eq, n, first_ts, last_ts, hop |
| Neo4j `[:PART_OF]` | seed to incident | (seed, incident) | source |
| Atlas `aml.alerts` | one alert | unique (tx_hash, address, alert_type) | alert_type (LIST_HIT, GRAPH_HIT, PASS_THROUGH), source (live/replay), event_time, latency_s, embedded watchlist snapshot |
| Atlas `aml.wallet_profiles` | one wallet | `_id` = address | features, incidents array, top 3 paths from Neo4j as embedded arrays |
| Atlas `aml.edges_bybit` | one gold hop edge, Bybit only (~13k docs) | `_id` = edge_id | from, to, hop, ts, eth_eq |
| Atlas `aml.explanations` | one explanation | `_id` = alert key | Claude JSON, model, validation results |
| Kafka `eth.transfers`, `eth.transfers.replay` | one transfer | message key = tx_hash | edge schema from `edge_schema.py` |

Atlas sizing: wallet_profiles capped at the top 50k wallets by risk plus all hop-1 wallets; alerts TTL index at 14 days.

---

## 5. Queries for `queries/`

Each query gets a file, a saved result (`queries/results/Qn.csv` or `.json`), a header comment with the question, the check and the cost or runtime.

| # | File | Store | Question answered | How the result is checked |
|---|---|---|---|---|
| Q1 | `q1_bronze_export.sql` | BigQuery | Extract all value-bearing ETH and whitelisted token transfers for one month | Dry-run bytes vs billed bytes in the cost log; row count in GCS Parquet equals the query's row count; Feb 21–Mar 10 subset reproduces F11 counts |
| Q2 | `q2_first_funded_dwell.sql` | BigQuery | For the Bybit window: per wallet, first inflow, first outflow (MIN/LEAD over partition), dwell and out/in | Matches F16 (median 0.08 h, 91.7% in 95–105%) from the DuckDB path |
| Q3 | `q3_hop_expansion.py` (Spark SQL) | Dataproc | Time-respecting hops 1–3 per incident with hub and contract pruning | Restricted to the Bybit window and hop ≤ 2, it returns 7,161 (ask-it-twice) |
| Q4 | `q4_passthrough_base_rate.sql` (Spark SQL) | Dataproc | Share of all EOAs in Q1 2025 with dwell ≤ 30 min and out/in 0.95–1.05 on ≥ 1 ETH, compared with tainted hop-1 wallets | Spot-check 10 random wallets against raw silver rows; lift = tainted share / population share |
| Q5 | `q5_pagerank_paths.cypher` | Neo4j + Graph Analytics | Weighted personalized PageRank from seeds; shortest path exploiter → THORChain router; variable-length hop count | PageRank top 20 overlaps the NetworkX stand-in top 20 (report overlap); path edges exist in gold hop_edges |
| Q6 | `q6_alert_windows.js` (MQL) | Atlas | Alerts per 5-minute window by type with `$setWindowFields` rolling counts, `$lookup` to wallet_profiles | Count equals the DuckDB count over `gold/alerts` Parquet for the same window |
| Q7 | `q7_atlas_search.js` | Atlas Search | Find explanations mentioning THORChain or bridges at hop 1, faceted by category | Every hit's narrative contains the term; facet totals sum to the hit count |
| Q8 | `q8_stream_passthrough.py` (Spark SS) | Dataproc | Live: an unlisted wallet receives from a watchlist wallet and forwards 95–105% within 60 min (stream-stream join with watermarks) | Replay of Feb 21–28 gives the same set as the batch join in DuckDB over the same edges |
| Q9 | `q9_backtest.sql` | DuckDB | Recall, lead time and precision@k for backtests A and B (Section 7) | Hand-verify 5 FBI wallets' first-flag times in BigQuery raw rows |

**Ask-it-twice triangle (one number, five methods): 7,161 distinct non-seed wallets within 2 hops of the Bybit seeds, Feb 21–Mar 10 2025.**

1. BigQuery SQL staged joins (done, F10).
2. DuckDB recursive walk (done, F10).
3. Spark SQL on bronze re-extracted to GCS (new). A match proves the 90-day extraction is complete for the window.
4. Cypher: `MATCH (s:Seed)-[:PART_OF]->(:Incident {id:'bybit'}) MATCH (s)-[r:SENT*1..2]->(w:Wallet) WHERE NOT w:Seed AND all(x IN r WHERE x.incident='bybit') RETURN count(DISTINCT w)`.
5. MQL `$graphLookup` over `aml.edges_bybit` from the Bybit seeds, maxDepth 1.

A second ask-it-twice for the stream: alerts in Atlas (MQL count) equal alerts in the GCS archive (DuckDB count) for the same replay. If any number differs, the slide shows the difference and the reason.

---

## 6. AI step

**Design.** `src/ai/explain_alerts.py` starts `mongodb-mcp-server --readOnly` over stdio with the Python `mcp` client. It passes the MCP tools to Claude (`claude-opus-5-5`, adaptive thinking, effort `medium`, structured output via `output_config.format`, server-side `fallbacks: "default"`). Claude reads the alert, the wallet profile and the Bybit edges through MCP and returns JSON:

`{alert_id, seed_address, incident_id, hops, path[], amount_eth_eq, first_tainted_ts, behaviour ∈ {pass_through_conduit, consolidator, exit_service, likely_innocent_recipient, unclear}, narrative, confidence}`

Results go to `aml.explanations`. The MongoDB user for MCP has the `read` role on `aml` only. The same MCP config drives Claude Desktop for the live demo.

**Validation (three checks, all in `src/ai/validate.py`, results in `docs/ai_validation.md`):**
1. **Fact check, automated, 100 alerts.** Every consecutive pair in `path` must be a `SENT` edge in Neo4j. `hops` must equal `hop_min` in gold. `amount_eth_eq` must be within 1% of gold. `seed_address` must be in silver labels. Report the share of explanations with zero errors and the error count by field.
2. **Behaviour label, 30 alerts.** Lam hand-labels 30 alerts blind to Claude's answer. Report agreement and Cohen's kappa. The rule-based label from gold features (dwell, out/in, is_exit) is a second reference on all 100.
3. **Ask-it-twice through MCP.** Ask Claude the 7,161 question. Its MQL must return 7,161. Log the MQL it wrote.

**Repo files for the AI step:**
- `skills/skills.md`: index of skills, when each applies, which files they touch.
- `skills/aml-alert-triage/SKILL.md`: steps to explain one alert, the output schema, the rule "cite only numbers returned by a tool", the behaviour definitions with thresholds.
- `skills/ask-it-twice/SKILL.md`: how to compute the key number in MQL and report the query.
- `skills/mcp/mongodb-mcp.example.json` and `.mcp.json`: read-only MCP config with the URI from an env var.
- `docs/agent_instructions.md`: system prompt used by `explain_alerts.py`, the model and settings, and how outputs are checked.

---

## 7. Findings that close the loop

The deck must land five measured conclusions. Each one answers part of the opening problem.

| # | Conclusion to land | Measurement |
|---|---|---|
| C1 | **Graph scoring finds the laundering wallets days before the list.** Backtest A: seed only the exploiter address, known at 2025-02-21 14:16 UTC. Held-out positives: the 51 FBI addresses published 2025-02-26 | Recall of the 51 at hop 1, 2 and 3. Median lead time = PSA time − first-flag time. We already know 42 of 51 received from the exploiter on day 0 (`exploiter_to_fbi.csv`), so expect ~82% recall at hop 1 with ~5 days of lead |
| C2 | **The same frozen settings work on a second incident.** Backtest B on Phemex with hub = 500, contracts terminal and the risk threshold tuned on Bybit | Recall and precision@k against Phemex labelled addresses |
| C3 | **The analyst queue stays small.** | Flagged wallets per day at risk ≥ 0.9, against a naive "flag everyone downstream" rule with no pruning (F9 shows that rule explodes). Report the reduction factor and precision@51, @100, @500 against FBI labels |
| C4 | **The pass-through signature is rare in normal traffic.** | Q4: population share against 91.7% in tainted hop-1 wallets; report lift |
| C5 | **Live scoring runs in seconds in the cloud.** | p50/p95 latency from Kafka ingest to Atlas write, blocks and edges processed, uptime hours, replay throughput (edges/s on 12 vCPU) |

List-only screening is the baseline in every row. It flags 0 of the 7,161 downstream wallets (F21) and nothing at all before Feb 26.

---

## 8. Deck and recording

Build with `slides/build/build_deck.js` (new `DECK_NAME=Final_Presentation`). Plain, numbers-first, short sentences. Each title states the finding. Fill bracketed numbers from runs.

| # | Section | Action title |
|---|---|---|
| 1 | Title | Graph scoring flagged Bybit laundering wallets [5] days before the FBI list |
| 2 | Problem | Exchanges screen deposits against lists, and the Bybit funds reached 7,161 wallets no list named |
| 3 | Audience and stakes | A compliance analyst needs a short ranked queue with reasons, within seconds of a deposit |
| 4 | Approach | Seed from published lists, expand through history, rank with PageRank, score every live transfer |
| 5 | Data sources | Six sources give 140M transfers of history and a live feed of 7,200 blocks a day (table: source, size, dates, fields, why) |
| 6 | Architecture map | Ten tools run the pipeline from Google Cloud, each with one job (diagram) |
| 7 | Layers and data model | Bronze keeps raw rows, silver cleans them, gold holds the scored graph (grain and keys table) |
| 8 | EDA: shape and quality | 73% of senders pay one receiver and 64% of token transfers are spam-prone tokens, so the pipeline follows 8 assets and stops at hubs |
| 9 | EDA: timing | Bybit funds reached 79 wallets in 24 hours and 5,266 in 7 days, so the watchlist refreshes during an incident |
| 10 | EDA: signature | Laundering wallets forward 92% of funds within 5 minutes, a pattern [x]% of all wallets show |
| 11 | Queries and checks | Five methods return the same 7,161 wallets (triangle graphic, query list with cost/runtime) |
| 12 | Result: backtest A | Seeded with the exploiter alone, the graph flagged [42] of 51 FBI wallets [5] days early |
| 13 | Result: held-out B and queue | Frozen settings recover [x]% of Phemex wallets with a queue of [n] wallets a day |
| 14 | Result: live and AI | Live transfers score in [1.x] s, and Claude's explanations cite [0] wrong numbers in 100 |
| 15 | Conclusions | Recommendation: refresh a graph watchlist every hour during an incident and route risk ≥ 0.9 to analysts |
| 16 | Demo and repo | Live demo and repo map |

**Recording (target 11:30, hard stop 14:00).**

| Time | Segment |
|---|---|
| 0:00–6:30 | Slides 1–15, about 25 s each, longer on 6, 11, 12 |
| 6:30–7:00 | GCP console: Dataproc jobs (batch succeeded, streaming running [n] h), Kafka VM, GCS layer folders |
| 7:00–8:00 | Streamlit on Cloud Run: live counters and latency. Start a paced replay of Bybit day 0 (`infra/replay_bybit.sh`) and watch GRAPH_HIT and PASS_THROUGH alerts arrive |
| 8:00–8:45 | Neo4j Browser: path exploiter → FBI wallet → hop 2 → THORChain router; PageRank top 10 |
| 8:45–9:15 | Atlas: Q6 window counts, Q7 search for "THORChain", `$graphLookup` returning 7,161 |
| 9:15–10:15 | Claude Desktop with MongoDB MCP: "Why was 0x36ed…94cb flagged?" Then the validation table |
| 10:15–11:30 | Repo walkthrough: README one-command run, `infra/`, `src/` by layer, `queries/` with results, `skills/`, `docs/` |

Record each demo segment once in advance as a backup clip.

---

## 9. Execution plan (ordered by points per hour)

**Tonight, Dec 8 (4 h)**
1. Student checklist below (1 h, in parallel with step 2).
2. Restructure the repo to Section 10. Init git, push to GitHub. (0.5 h)
3. Create bucket. Dry-run and run the three monthly bronze exports plus contracts. Log bytes. (1 h, mostly waiting)
4. Create `ftm-kafka` VM, start Redpanda and the live listener with the Alchemy key. Add `eth_getLogs` for the 8 tokens. Leave it running all night. (1.5 h)

**Dec 9 (12 h)**
5. Dataproc cluster. Silver jobs, gold hops, Spark ask-it-twice = 7,161. (3 h)
6. Features, Q4 base rate, backtest A in DuckDB (Q9). (2 h)
7. Neo4j load, Graph Analytics PageRank, Cypher paths, Cypher 7,161. Fallback if Graph Analytics fails in 45 min: compute PageRank with the existing NetworkX script and write scores back as properties. (2.5 h)
8. Spark SS job on Dataproc reading the VM's Kafka, writing to Atlas and GCS. Add the Q8 pass-through join. Unpaced replay of Feb 21–28 for throughput and the stream ask-it-twice. Then leave it running. (2.5 h)
9. Atlas collections, indexes, Atlas Search index, Q6/Q7, `$graphLookup` 7,161. (1.5 h)
10. Write the data-sources and data-model slides now. (0.5 h)

**Dec 10 (12 h)**
11. AI step: `explain_alerts.py`, `validate.py`, skills files, 30 hand labels by Lam. (2.5 h)
12. Streamlit on Cloud Run. (2 h)
13. Backtest B, Phemex. (2 h)
14. Figures and full deck rebuild. (3 h)
15. README, `queries/results/`, architecture diagram, a full rehearsal run of `run_all.sh --from silver`. (2.5 h)

**Dec 11 morning**
16. Record (2 h), make the zip, submit. Then delete the Dataproc cluster and stop the VM.

**Cut lines, in this order if time runs short:**
1. Infini trace, Atlas Vector Search, any GKE or Airflow work. Cut first.
2. Backtest B. Report backtest A and the queue only.
3. Streamlit on Cloud Run. Run Streamlit locally against the cloud stores.
4. Hop 3. Keep hops ≤ 2.

**Never cut:** bronze on GCS processed by Dataproc, Neo4j with Cypher and PageRank, live Alchemy → Kafka VM → Spark on Dataproc → Atlas, the ask-it-twice triangle, Claude with validation, the data-sources and data-model slides, the backtest A result.

**Only the student can do these (do them first, tonight):**
- [ ] MongoDB Atlas: M0 cluster on GCP us-central1; users `aml_writer` (readWrite on `aml`) and `aml_reader` (read on `aml`); network access 0.0.0.0/0 for this week; share both URIs.
- [ ] Neo4j Aura: AuraDB Free instance (save the password file) and Aura API client ID/secret for Graph Analytics sessions.
- [ ] Alchemy: free account, Ethereum Mainnet app, HTTP and WSS URLs.
- [ ] Anthropic: run `ant auth login` or create an API key; add ~$10 of credit.
- [ ] GitHub: public repo `follow-the-money` and push access for the agent.
- [ ] GCP: confirm December BigQuery usage in Billing → Reports; set a $75 budget alert; grant the agent's gcloud account Dataproc Editor and Compute Admin on the project. Do not enable GKE.
- [ ] Put all keys in Secret Manager (or a local `.env` that stays out of git).
- [ ] Hand-label 30 alerts on Dec 10. Record the voice-over on Dec 11.

---

## 10. Repo layout for the final

```
README.md                 problem, architecture image, one-command run, results table, demo link
.env.example              every variable name, no values
infra/
  run_all.sh              runs steps 00–90 in order; --from <step> to resume
  00_setup.sh             bucket, VM, Dataproc cluster, Atlas indexes, Neo4j constraints
  down.sh                 deletes cluster, stops VM
  vm/docker-compose.yml   Redpanda, Console, listener, replay producer
  replay_bybit.sh         paced replay for the demo
src/
  bronze/                 export_bigquery.py, pull_labels.py, pull_prices.py
  silver/                 silver_transfers.py, silver_addresses.py, silver_labels.py
  gold/                   gold_hops.py, gold_features.py, watchlist.py
  graph/                  load_neo4j.py, pagerank_gds.py, score_graph.py (stand-in kept)
  serve/                  load_mongo.py, app/ (Streamlit + Dockerfile)
  streaming/              listener, producer, spark_score_stream.py
  ai/                     explain_alerts.py, validate.py
  eda/                    existing EDA scripts
queries/                  Q1–Q9 files + results/
skills/                   skills.md, aml-alert-triage/, ask-it-twice/, mcp/
docs/                     advisor_memo.md, architecture.png, data_model.md, ai_validation.md, cost_log.md, agent_instructions.md
data/                     small local samples only; gitignore the rest
figures/  slides/         deck generator and final deck
findings.md  plan.md
```

README run section: `cp .env.example .env`, fill keys, `bash infra/run_all.sh`. Expected runtime and cost go on one line under the command.
