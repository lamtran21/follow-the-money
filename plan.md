# Follow the Money: Real-Time Wallet Risk Scoring on Ethereum

**Author:** Lam Tran (lhtran@uchicago.edu)
**Course:** Scalable Data Systems & AI Pipelines, Final Project
**Constraints:** Google Cloud free tier ($300 / 90-day trial credit + Always Free), free tiers of every other tool, about 1 day of build time.

---

## 1. Business problem

**Who has it:** compliance and anti-money-laundering (AML) teams at crypto exchanges, fintech apps, payment processors and custodians that accept on-chain deposits.

**The problem:** stolen and sanctioned funds rarely arrive directly. They are moved through chains of intermediate wallets ("hops"), split, swapped and recombined before reaching an exchange deposit address. Screening a deposit only against a list of known-bad addresses misses anything one or two hops removed. Flagging every wallet that touched a bad wallet freezes innocent customers.

**Why it matters:**
- In February 2025, North Korea's Lazarus Group (TraderTraitor) stole about $1.5B in ETH from the exchange Bybit. The FBI published the laundering addresses so that exchanges could block the funds ([FBI IC3 PSA](https://www.ic3.gov/psa/2025/psa250226)).
- US sanctions screening applies to crypto businesses. Exchanges have to decide in seconds whether to credit, hold or report a deposit.
- The labels change. Treasury removed Tornado Cash from the SDN list on March 21, 2025 ([Treasury](https://home.treasury.gov/news/press-releases/sb0057)), so screening logic has to track list updates.

**What a good answer changes:** every incoming transfer gets a risk score based on how close, and how strongly connected, its source is to known illicit wallets. The score arrives in seconds, with an explanation. Analysts review a short ranked queue instead of a flood of alerts. The result is fewer missed illicit deposits and fewer false freezes.

**Core questions:**
1. How far (in hops), and through which wallets, do funds from known illicit addresses spread within N days?
2. Which wallets are the most central conduits of illicit flow (PageRank or propagated risk)?
3. In real time, which new transfers touch high-risk wallets, and how fast can we flag them?
4. Case study: tracing the Bybit laundering (Feb 21 – Mar 10, 2025).

---

## 2. Data sources

| # | Source | Where it lives / access | Size / velocity | Rights | What makes it hard |
|---|---|---|---|---|---|
| 1 | **Ethereum full history**: `bigquery-public-data.crypto_ethereum` (`transactions`, `token_transfers`, `traces`, `blocks`) | Google BigQuery public dataset, queried in place; partitioned by `block_timestamp` | Multi-TB; billions of transactions since 2015; refreshed within minutes | Public dataset (Google Cloud public datasets program) | Scale; heavy-tailed degree (exchange and router "hub" wallets); ETH and ERC-20 flows sit in different tables; contract vs. person-owned wallets |
| 2 | **Live Ethereum blocks**: Alchemy (or Infura) WebSocket `newHeads` + HTTP `eth_getBlockByNumber` | Node-provider free tier | A new block every ~12 s (~7,200/day), roughly 1.5–2M transactions/day, 24/7 | Provider ToS (free tier) | Chain reorganizations; free-tier usage is billed per byte, so subscribe to headers only; idempotent ingestion |
| 3 | **OFAC SDN crypto addresses** | Treasury SDN list; parsed mirror at [0xB10C/ofac-sanctioned-digital-currency-addresses](https://github.com/0xB10C/ofac-sanctioned-digital-currency-addresses) | Dozens of ETH addresses; changes over time | US government public data (mirror under MIT license) | Delistings (Tornado Cash, Mar 2025); needs effective dates |
| 4 | **FBI Bybit / TraderTraitor addresses** | [FBI IC3 PSA 250226](https://www.ic3.gov/psa/2025/psa250226) | About 50 ETH addresses | US government public | Manual extraction; a point-in-time list |
| 5 | **Scam / phishing labels** | [ScamSniffer scam-database](https://github.com/scamsniffer/scam-database) | Thousands of addresses | GPL-3.0 (use for labels; don't redistribute modified copies) | Noisy; community-sourced; varying freshness |
| 6 | **Token prices** (for USD value) | CoinGecko free API, or a daily price table | Daily bars for ETH, USDT, USDC | Free-tier terms | Only needed for USD aggregates; keep it daily |

**Why this meets the big-data rule (both ways):**
- **Volume:** the Ethereum history is multi-terabyte. It won't fit on a laptop's disk, let alone in memory. We process it in place (BigQuery, plus Spark through the BigQuery connector) instead of downloading it.
- **Velocity:** an unbounded live stream of blocks is processed as it arrives with Spark Structured Streaming.

---

## 3. Approach

Start from a seed set of known-bad wallets (sources 3–5). Expand outward through the full transaction history, up to 2 hops within a time window, using partition-pruned BigQuery queries and Spark. Load the resulting subgraph into Neo4j. There, PageRank and risk propagation rank which wallets are the key conduits. Export the scored watchlist.

In parallel, stream new blocks through Kafka into Spark Structured Streaming. Each incoming transfer is joined against the watchlist and scored, and alerts land in MongoDB Atlas. Claude, through the MongoDB MCP server, explains each alert in plain English. Its explanations are checked against the graph facts and against held-out labels. A Streamlit dashboard shows the live alert feed, the Bybit replay and the graph findings.

### Tools, one job each (7 of the required 10)

| Tool | Job | Where it runs (free tier) |
|---|---|---|
| **Kafka** (Redpanda in Docker) | Buffers live block/transaction events; also replays historical windows | Local Docker, or an e2 VM on trial credit |
| **Spark** (batch + Structured Streaming) | Batch: hop expansion and feature building over history. Streaming: windowed scoring of live transfers against a broadcast watchlist | Dataproc cluster with 8 vCPU or fewer, or a single VM (trial credit) |
| **Event-driven ingestion + Cloud Run / Functions** | WebSocket listener fires on each new block and publishes to Kafka; Streamlit served on Cloud Run | Cloud Run free tier (2M requests/month) |
| **MongoDB Atlas** | Documents: alerts, wallet profiles, Claude explanations; Atlas Search over alert narratives | Atlas M0 (512 MB) |
| **Neo4j** (graph + PageRank) | Wallet-flow graph; PageRank and k-hop risk propagation | AuraDB Free + Aura Graph Analytics |
| **Search & vector DB** | Atlas Search (and Vector Search, if available on M0) over alert and label text | Atlas M0 |
| **RAG & MCP** | Claude over the MongoDB MCP server (read-only) answers "why was this flagged?" | Claude Desktop / API (small spend) |

Supporting stores: **BigQuery** (warehouse; history stays in place), **Parquet on GCS + DuckDB** (scored watchlist and graph edges exported as columnar files for fast local SQL).

**Why each store fits its access pattern:**
- *BigQuery:* scanning terabytes of history by time partition. Only the referenced columns and partitions are billed.
- *Parquet/DuckDB:* reading a fixed, columnar edge list for analysis and the "ask it twice" check.
- *MongoDB:* nested, variable-shape alert and profile documents, read by key, plus full-text search.
- *Neo4j:* multi-hop path traversal and centrality, which would be repeated self-joins in SQL.

**Why scale out:** a 2-hop expansion over even a 30-day window joins tens of millions of transfers against themselves. Without pruning, the full-history version needs hundreds of GB of shuffle, which is too much for one machine's memory. BigQuery and Spark distribute that join. The same Spark job runs unchanged on a larger window when more compute is available.

---

## 4. Requirement checklist

| Requirement | How it is met |
|---|---|
| 1. Business problem | AML/sanctions screening for crypto deposits (Section 1) |
| 2. Data sources | Six real, reachable sources with access, rights and difficulties (Section 2) |
| 3. Big data | Multi-TB history processed in place **and** a live stream with Spark Structured Streaming |
| 4. EDA | See Section 5 |
| 5. Complex queries | Recursive hop joins across `transactions` and `token_transfers`; window functions (first-funded, peel chains, time-to-exchange); joins to label sets; Atlas Search stages; numbers checked |
| 6. Pipeline with 3+ tools | Kafka → Spark → MongoDB / Neo4j → Streamlit + Claude MCP |
| Scale out | BigQuery + Spark on Dataproc, with the reason given above |
| Right store | Section 3 |
| Search or streaming | Both: Atlas Search and Spark Structured Streaming |
| AI step, output checked | Claude explanations checked against graph facts and held-out labels (Section 6) |
| Ask it twice | Section 7 |
| Visual findings / live demo | Streamlit: live alert feed, Bybit replay timeline, graph view, top-conduit table |

---

## 5. EDA plan

- **Shape:** rows per table for the analysis window; distinct addresses; contract vs. person-owned share.
- **Distributions:** transfer value (log scale), in/out degree (expect a power law), gas price, transactions per block over time.
- **Missing / odd values:** zero-value transfers, dust spam, failed transactions (`receipt_status = 0`), tokens with missing decimals.
- **Outliers:** exchange hot wallets and DEX routers with millions of counterparties. These are excluded or capped in hop expansion.
- **Possible surprises:**
  - How quickly the Bybit funds fanned out (hours, not days).
  - How many hop-2 wallets are actually exchanges.
  - How much risk concentrates in a few conduit wallets.

---

## 6. AI step and validation

- **Task:** for each alert, Claude (over the MongoDB MCP server, read-only) writes a short explanation: which seed it traces to, how many hops, value, timing, and a risk category (sanctions / hack proceeds / scam / mixer).
- **Checks:**
  1. **Fact check:** every number Claude cites (hops, value, seed address) is checked against the graph and SQL facts. Report the factual-error rate.
  2. **Category check:** hold out 20% of the labelled addresses; compare Claude's category with the true label and report a confusion matrix.
  3. **Hand check:** manually review 30 alerts; report precision.

---

## 7. "Ask it twice"

Key number: **the count of distinct wallets within 2 hops of the Bybit seed addresses during Feb 21 – Mar 10, 2025.**

1. Computed in **BigQuery SQL** (recursive joins on `token_transfers` ∪ `transactions`).
2. Computed in **Neo4j Cypher** (variable-length path match on the loaded subgraph).
3. Optional third: total flagged USD value in **MongoDB MQL** (aggregation pipeline) vs. **DuckDB SQL** over the Parquet export.

The numbers must agree. If they don't, explain the difference (hub-pruning rules, time-window boundaries).

---

## 8. Free-tier budget

| Resource | Free limit | Planned use |
|---|---|---|
| BigQuery queries | 1 TiB/month | ~0.5 TiB (30-day window hop scans ~20 GB each; one full-history check). Dry-run everything; set `maximum_bytes_billed` |
| BigQuery storage | 10 GiB | Derived tables under 5 GiB |
| Cloud Storage | 5 GB (US regions) | Parquet exports under 2 GB |
| Cloud Run | 2M requests/month | Dashboard + listener; far below the limit |
| Compute (Dataproc / VM) | $300 trial credit; **8-vCPU cap per trial project** | Dataproc cluster of 8 vCPU or fewer for ~2–3 h, or one e2-standard-4 VM; est. $10–25 |
| Dataproc Serverless | Default batch exceeds the 8-vCPU cap | Avoid, or shrink driver/executor cores |
| GKE | Management fee covered by credit; nodes are billed | Skip, or mention as the scale-out path |
| Cloud Composer | No free tier | Not used; Airflow (if used) runs in local Docker |
| MongoDB Atlas M0 | 512 MB hard cap | Alerts + profiles only (under 100 MB) |
| Neo4j AuraDB Free | 200k nodes / 400k relationships; Graph Analytics: 1 session, 2 GB, 4 h | Cap the subgraph at ~150k nodes |
| Alchemy free tier | Monthly compute-unit quota; WebSockets billed per byte | `newHeads` only (~0.3M units/day) + selective block fetches |
| Claude API | Paid per token | ~$2–5 |

---

## 9. One-day build schedule (~12 h)

| Hours | Work |
|---|---|
| 0–1 | Accounts and keys: GCP trial, BigQuery, Atlas M0, AuraDB Free, Alchemy, Anthropic; repo skeleton; docker-compose (Redpanda, Spark) |
| 1–3 | Seed labels → BigQuery table; dry-run and run the hop-1 and hop-2 expansions (30-day window, hub pruning); export edges to Parquet |
| 3–4 | EDA notebook (DuckDB over Parquet + BigQuery aggregates) |
| 4–5 | Load the subgraph into Neo4j; PageRank / risk propagation; write scores back; export the watchlist |
| 5–7 | Streaming: WebSocket listener → Kafka → Spark Structured Streaming → MongoDB alerts; **replay mode** for the Bybit window |
| 7–8 | Claude over MongoDB MCP: alert explanations; validation (fact check, held-out labels) |
| 8–9 | Ask it twice (BigQuery SQL vs. Cypher; MQL vs. DuckDB) |
| 9–11 | Streamlit dashboard on Cloud Run: live feed, replay timeline, graph view, top conduits |
| 11–12 | Write-up, screenshots, recorded demo backup |

**Scope cuts already applied:**
- Depth 2 only, a 30-day window, ETH + USDT/USDC only.
- No GKE, no Airflow.
- Claude explains alerts rather than acting as a full classifier.

---

## 10. Risks and mitigations

| Risk | Mitigation |
|---|---|
| Hub explosion at hop 2 (exchanges, routers) blows past Aura caps and BigQuery bytes | Exclude labelled exchanges and contracts; cap degree; stop expanding at ~150k nodes |
| Live stream yields no hits during the demo | Replay mode pushes the Bybit window through Kafka; the live stream shows throughput and latency |
| Quota traps (8-vCPU trial cap, 512 MB Atlas, single Aura session, Alchemy bandwidth) | Sized above; dry-run BigQuery; headers-only WebSocket |
| Label validity (delistings, noisy lists) | Effective-dated labels; Tornado Cash marked "mixer", not "sanctioned"; hand-checked precision |
| Circular evaluation (Claude vs. labels it can see) | Hold out labels; Claude sees only graph facts, not the label field |

---

## 11. Deliverables

1. Proposal slides (Who / What / How / Data): `Proposal_Slides.html` → exported to PDF.
2. Code repository: ingestion, Spark jobs, Neo4j loader, Streamlit app, MCP config.
3. EDA notebook and findings.
4. Final write-up/deck with charts, the "ask it twice" result, AI validation and a live demo.

---

## 12. To verify before building

- [ ] Current partitioning and column names in `crypto_ethereum` (dry-run byte estimates).
- [ ] Atlas M0 Search index limit and Vector Search availability.
- [ ] Alchemy free-tier compute-unit quota (sources conflict).
- [ ] Exact FBI Bybit address list.

---

## 13. Execution log (progress-update phase, started 2026-11-15)

Status key: [x] done · [~] in progress · [ ] not started · [!] blocked

**Accounts / access rule:** every Google Cloud (and future Airflow) call goes through **llamatrn212@gmail.com**, project `project-2ca76245-f5c5-4ca6-924`. ADC on this machine points to a different account, so Python never uses ADC: `src/common/gcp.py` gets an access token from `gcloud auth print-access-token --account=llamatrn212@gmail.com`. Verified with `SELECT session_user()`.

| Step | Status | Notes |
|---|---|---|
| Verify `crypto_ethereum` schema + byte estimates (Sec. 12 item 1) | [x] | Tables are now **views** with no partition metadata shown, but partition pruning still works. Dry-runs for Feb 21 – Mar 10 2025: traces ≈19 GB (from/to/value/status/call_type/ts), token_transfers ≈10 GB, transactions ≈3 GB |
| Exact FBI Bybit address list (Sec. 12 item 4) | [x] | 51 ETH addresses parsed from IC3 PSA I-022625-PSA |
| BigQuery helper with dry-run + byte cap + cost log | [x] | `src/common/gcp.py`, log in `data/bq_cost_log.csv` |
| Seed label table (FBI, OFAC, ScamSniffer) → BigQuery `aml.seeds` | [x] | 2,705 seeds; exploiter seed verified on-chain (findings F5) |
| Hop-1 / hop-2 expansion, time-respecting, hub-pruned | [x] | `src/batch/run_hops.py` + `sql/`; 41 + 67 GB billed. Hub threshold of 500 alone was not enough → added contract pruning (F9) |
| Contract tagging → contracts are terminal nodes | [x] | `aml.contract_flags`, 4.95 GB |
| Ask it twice: BigQuery vs DuckDB | [x] | Both give 7,161 (2,372 / 4,789), F10. Neo4j Cypher is the planned third method |
| Export edges to Parquet; DuckDB EDA | [x] | `data/parquet/`, `src/eda/` |
| Population EDA in BigQuery | [x] | about 10 GB; F11–F13 |
| Graph scoring (PageRank / risk propagation) | [x] (stand-in) | NetworkX personalized PageRank, value-weighted restarts → `data/parquet/watchlist.parquet` (F19–F20). Port to Neo4j Aura next |
| Figures | [x] | `figures/*.png` via `src/eda/make_figures.py` |
| Streaming skeleton (Redpanda → Spark SS → alerts) | [x] (local) | Ran end to end in Docker on synthetic replays; alert counts exact, p50 latency 1.15 s (F22). MongoDB sink and live Alchemy listener not run yet |
| MongoDB Atlas, Claude MCP, Streamlit | [ ] | Need accounts; after the progress update |
| Service labels (exchange / bridge / DEX) for terminals | [ ] | Needed to name exits (THORChain etc.) in-pipeline, not from explorers |
| Daily prices for USD values | [ ] | Fixed $2,500/ETH assumption for now |
| Airflow DAG for the batch steps (local Docker, llamatrn212 account) | [ ] | Optional; batch steps are already scripted in order |
| Progress-update slides | [x] | `slides/Progress_Update_v4.pptx` (current; plain-language tool names, no footers, inline hyperlinked sources): neutral header titles (Problem → Motivation → Data model and architecture → EDA ×2 → Pipeline status → Validation → Results 1–3 → Next steps); findings stated in the body; architecture diagram from sources to live feed with grain/keys per store. Generator `slides/build/build_deck.js` (`DECK_NAME` env sets the output file); earlier drafts `build_deck_v1.js`–`build_deck_v3.js` |

**BigQuery spend so far:** about 127 GB billed (`data/bq_cost_log.csv`), about 12% of the 1 TiB monthly free tier.

**Design changes made while building:**
1. ETH flows come from `traces` (`call_type='call'`, `status=1`, `value>0`) instead of `transactions`. The Bybit theft itself was an internal call from Bybit's Safe wallet, so it never appears as `transactions.value`. Traces cover both top-level and internal transfers.
2. Token flows are whitelisted: WETH, USDT, USDC, DAI, stETH, wstETH, mETH, cmETH. Spam tokens forge `Transfer` events (F6).
3. Contracts are terminal nodes, in addition to the degree-500 hub rule (F9).
4. The case study runs on the Bybit seeds. Most OFAC and ScamSniffer seeds were dormant in the window (F7).
5. Risk propagation uses value-weighted restart mass (F19).

## Sources

- [BigQuery public datasets / sandbox](https://docs.cloud.google.com/bigquery/docs/sandbox)
- [Ethereum ETL in BigQuery](https://ethereum-etl.readthedocs.io/en/latest/google-bigquery/)
- [Google Cloud free features and trial](https://docs.cloud.google.com/free/docs/free-cloud-features)
- [Serverless for Apache Spark quotas (8-CPU trial cap)](https://docs.cloud.google.com/dataproc-serverless/quotas)
- [Dataproc pricing](https://cloud.google.com/dataproc-serverless/pricing)
- [GKE pricing](https://cloud.google.com/kubernetes-engine/pricing)
- [Atlas Free Cluster Limits](https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/)
- [MongoDB MCP server](https://github.com/mongodb-js/mongodb-mcp-server)
- [Aura Graph Analytics on AuraDB Free](https://neo4j-aura.canny.io/changelog/aura-graph-analytics-is-now-available-on-auradb-free)
- [Neo4j Aura Free tier FAQ](https://support.neo4j.com/s/article/16094506528787-Support-resources-and-FAQ-for-Aura-Free-Tier)
- [Alchemy WebSocket pricing](https://www.alchemy.com/support/how-are-websockets-priced)
- [Confluent Cloud free trial](https://docs.confluent.io/cloud/current/get-started/free-trial.html)
- [FBI IC3 PSA on Bybit / TraderTraitor](https://www.ic3.gov/psa/2025/psa250226)
- [Treasury: Tornado Cash delisting](https://home.treasury.gov/news/press-releases/sb0057)
- [OFAC sanctioned digital currency addresses (parsed)](https://github.com/0xB10C/ofac-sanctioned-digital-currency-addresses)
- [ScamSniffer scam database](https://github.com/scamsniffer/scam-database)
