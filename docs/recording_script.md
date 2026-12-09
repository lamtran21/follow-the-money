# Recording script (target 11:30, hard stop 14:00)

Deck: `slides/Final_Presentation.pptx` (rebuild: `node slides/build/build_final.js`). The speaker notes on each slide hold the exact words for that slide, timed below. Numbers in `[[ ]]` come from `slides/build/final_numbers.json`; fill them before recording.

## Before you hit record

| Check | Command or place |
|---|---|
| Streaming job running for 24 h or more | `gcloud dataproc jobs list --region=us-central1 --cluster=ftm-spark --state-filter=active` |
| Kafka VM up, topic has traffic | `gcloud compute ssh ftm-kafka --zone=$ZONE -- docker exec redpanda rpk topic describe eth.transfers -p` |
| Dashboard reachable | open the Cloud Run URL of service `ftm-dashboard` |
| Neo4j Browser logged in | Aura console, or http://localhost:7474 for `ftm-neo4j`; paste the two `:param` lines from `queries/q5_demo_browser.cypher` |
| Atlas reachable | `mongosh "$MONGODB_URI_READ" --eval "db.getSiblingDB('aml').alerts.countDocuments()"` |
| Ollama warm | `ollama run qwen2.5:7b "ok"` (first load takes about 10 s; warm it before recording) |
| Windows open, in order | PowerPoint (presenter view), GCP console, dashboard, Neo4j Browser, Atlas Data Explorer or a mongosh terminal, terminal for the analyst, VS Code on the repo |
| Backup clips | record each demo segment once in advance; swap in a clip if a live step stalls |

## Minute by minute

### 0:00-6:30 Slides 1-15 (speaker notes are the script)

| Time | Slide | Length | Say (summary; full text in notes) |
|---|---|---|---|
| 0:00 | 1 Title | 20 s | Headline: flagged laundering wallets `[[lead_days]]` days before the FBI list. Order of the talk. |
| 0:20 | 2 Problem | 25 s | Lists miss downstream wallets: 7,161 within 2 hops, 0 listed, 627,837 ETH-eq at hop 1. |
| 0:45 | 3 Audience | 20 s | Analyst decides credit, hold or report in seconds. FBI list came 5 days late. |
| 1:05 | 4 Approach | 25 s | Seed, expand, rank, score live, explain. Baseline: exact list match. |
| 1:30 | 5 Data sources | 30 s | Seven sources, 154.4M transfers, 7,200 blocks a day. Why traces matter. |
| 2:00 | 6 Architecture | 40 s | Walk the map left to right, then the live lane. One job per tool. Ollama over MCP. |
| 2:40 | 7 Layers and model | 30 s | Bronze, silver, gold. Grain and keys. `edge_id`. |
| 3:10 | 8 EDA quality | 20 s | 73% one receiver, 64% unknown tokens: whitelist and hub stops. |
| 3:30 | 9 EDA timing | 20 s | 79 in 24 h, 5,266 in 7 days: refresh the watchlist. |
| 3:50 | 10 EDA signature | 25 s | Median hold 4.8 min, 91.7% pass-through, population `[[pop_sig_pct]]`%. |
| 4:15 | 11 Queries and checks | 35 s | Five methods, one number. Ten query files with checks. |
| 4:50 | 12 Backtest A | 35 s | Exploiter-only seed, `[[fbi_hop1]]` of 51 at hop 1, `[[lead_days]]` days lead. |
| 5:25 | 13 Backtest B and queue | 20 s | Phemex `[[phemex_recall]]`%, queue `[[queue_day]]` a day. |
| 5:45 | 14 Live and AI | 25 s | p50 `[[p50_s]]` s; `[[ai_clean_pct]]`% of explanations with zero errors. |
| 6:10 | 15 Conclusions | 20 s | Recommendation. "Now the demo." Switch to slide 16 and leave it up as you change windows. |

### 6:30-7:00 Google Cloud console (30 s)

1. **Dataproc > Jobs**, filter cluster `ftm-spark`. Point at the batch jobs (`silver_transfers`, `silver_addresses`, `gold_hops`, `gold_features`) with status Succeeded and the streaming job `spark_score_stream` with status Running, `[[uptime_h]]` hours.
   - Say: "Batch jobs built silver and gold from 154.4 million bronze rows. The streaming job has run for `[[uptime_h]]` hours."
2. **Compute Engine > VM instances**: `ftm-kafka`, e2-standard-2, running.
3. **Cloud Storage > bucket** `ftm-aml-2ca76245`: open `bronze/`, `silver/`, `gold/` in turn.
   - Say: "Three layers, three folders. Bronze is 41.7 GB of Parquet."

Terminal fallback:
```bash
gcloud dataproc jobs list --region=us-central1 --cluster=ftm-spark --limit=10
gcloud storage ls gs://ftm-aml-2ca76245/
gcloud storage du -s gs://ftm-aml-2ca76245/bronze/
```

### 7:00-8:00 Streamlit dashboard on Cloud Run (60 s)

1. Open the `ftm-dashboard` URL. Show the live counters: blocks processed, transfers scored, p50 and p95 latency.
   - Say: "These are live mainnet blocks from Alchemy, scored in `[[p50_s]]` seconds at the median."
2. Start the paced replay of Bybit day 0 in a terminal:
   ```bash
   bash infra/replay_bybit.sh
   ```
3. Back on the dashboard, watch `GRAPH_HIT` and `PASS_THROUGH` alerts arrive in the alert feed. Click one alert to show its wallet profile, hop and risk score.
   - Say: "Each alert carries its hop, its risk score and the path back to the seed."

### 8:00-8:45 Neo4j Browser (45 s)

Run from `queries/q5_demo_browser.cypher`, one at a time:
```cypher
:param exploiter => '0x47666fab8bd0ac7003bce3f5c3585383f09486e2';
:param thorchain => '0xd37bbe5744d730a1d98d8dc97c42f0ca46ad7146';

// shortest money path exploiter -> THORChain router (3 hops)
MATCH (x:Wallet {address: $exploiter}), (t:Wallet {address: $thorchain})
MATCH p = shortestPath((x)-[:SENT*..6]->(t))
RETURN p;

// top 10 PageRank conduits and the seeds that paid them
MATCH (w:Wallet) WHERE NOT w:Seed AND NOT w.is_contract AND EXISTS { (w)-[:SENT]->() }
WITH w ORDER BY w.ppr DESC LIMIT 10
MATCH p = (s:Seed)-[:SENT]->(w)
RETURN p;
```
- Say: "Exploiter to an FBI wallet, 10,000 ETH. Then 59 ETH to a new wallet, then the THORChain router, which bridges to Bitcoin. Three hops, four days."
- Path in `queries/results/q5_shortest_path_thorchain.csv`: exploiter > `0x0927...1377` (FBI) > `0xfd94...2276` > THORChain router.

### 8:45-9:15 Atlas and MQL (30 s)

In a mongosh terminal (or Atlas Data Explorer):
```bash
mongosh "$MONGODB_URI_READ" queries/q6_alert_windows.js     # alerts per 5-minute window, rolling counts
mongosh "$MONGODB_URI_READ" queries/q7_atlas_search.js      # explanations that mention THORChain, faceted
mongosh "$MONGODB_URI_READ" queries/q10_graphlookup_ask_twice.js   # $graphLookup 2-hop count
```
- Say on Q10: "The same question in MQL: 7,161 wallets, 2,372 at hop 1 and 4,789 at hop 2."

### 9:15-10:15 Ollama analyst over the MongoDB MCP server (60 s)

```bash
python -m src.ai.chat "Why was 0x36ed3c0213565530c35115d93a80f9c04d94e4cb flagged?"
```
1. Let the tool calls scroll: each line is an MCP call (`find`, `aggregate`) against Atlas with the read-only user.
2. Read the answer: seed, hops, amount (10,000 ETH in, 10,000 ETH out, one receiver), behaviour `pass_through_conduit`.
   - Say: "The model is `[[ai_model]]`, running locally in Ollama. It sees Atlas only through the read-only MCP server, and it may cite only numbers a tool returned."
3. Ask the ask-it-twice question:
   ```bash
   python -m src.ai.chat "How many distinct non-seed wallets are within 2 hops of the Bybit seeds? Show the MQL."
   ```
   - Say: "Its MQL returns `[[ai_mql]]`."
4. Switch to `docs/ai_validation.md`: the validation table.
   - Say: "`[[ai_clean_pct]]`% of `[[ai_n]]` explanations have zero factual errors. Of `[[ai_cited]]` numbers the model cited, `[[ai_wrong]]` were outside the facts."

### 10:15-11:30 Repo walkthrough (75 s)

In VS Code or on GitHub (`[[repo_url]]`):

| Time | Open | Say |
|---|---|---|
| 10:15 | `README.md` | Problem, architecture, one command: `cp .env.example .env`, then `bash infra/run_all.sh`. Results table. |
| 10:30 | `infra/` | `run_all.sh` runs steps 00 to 90 and resumes with `--from`. `00_setup.sh` builds the bucket, VM and cluster. `down.sh` tears it down. |
| 10:40 | `src/` | One folder per layer: `bronze/`, `silver/`, `gold/`, then `graph/`, `streaming/`, `serve/`, `ai/`. |
| 10:55 | `queries/` and `queries/results/` | Q1 to Q10; open `q10_graphlookup_ask_twice.js` to show the header: question, store, check, cost. |
| 11:05 | `skills/` | `skills.md` index; `aml-alert-triage/SKILL.md` holds the rule "cite only numbers a tool returned"; `mcp/` holds the read-only MCP config. |
| 11:15 | `docs/` | `architecture.png`, `data_sources.md`, `data_model.md`, `ai_validation.md`, and `agent_instructions.md`: the rulebook every build agent followed. |
| 11:25 | close | "Every number in the deck has a query file and a saved result. Thank you." |

## After recording

1. Upload the video and put the link in `recording_url` in `slides/build/final_numbers.json` and in `README.md`.
2. Rebuild the deck: `node slides/build/build_final.js`.
3. Stop billed resources: `bash infra/down.sh` (deletes the Dataproc cluster, stops the VM).
