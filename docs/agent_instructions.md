# Agent instructions

This project was built with Claude Code agents working in parallel. This file is the rulebook every build agent received. The plan they executed is `docs/advisor_memo.md`, written by an advisor agent and approved by Lam.

## Roles

| Agent | Owns (writes only here) | Job |
|---|---|---|
| Advisor | `docs/advisor_memo.md` | Rubric gap review, architecture, scale target, data model, queries, deck outline, schedule |
| W1 Batch | `src/bronze/export_bigquery.py`, `src/silver/`, `src/gold/`, `infra/dataproc/`, `queries/q1–q4, q9`, `docs/results/w1_batch.md` | BigQuery → GCS bronze, Spark silver and gold on Dataproc, backtest |
| W2 Labels | `src/bronze/pull_labels.py`, `src/bronze/pull_prices.py`, `data/seeds/incidents/`, `data/labels/`, `docs/results/w2_labels.md` | New incident seeds with on-chain checks, exits table, daily prices |
| W3 Graph | `src/graph/`, `queries/q5*`, `docs/results/w3_graph.md` | Neo4j load, PageRank, paths, Cypher ask-it-twice |
| W4 Streaming | `src/streaming/`, `infra/vm/`, `infra/stream_*.sh`, `infra/replay_bybit.sh`, `queries/q8*`, `docs/results/w4_streaming.md` | Live listener → Kafka → Spark Structured Streaming → MongoDB + GCS |
| W5 Serve | `src/serve/`, `queries/q6*, q7*, q10*`, `docs/results/w5_serve.md` | MongoDB collections, indexes, Atlas Search, MQL, Streamlit dashboard |
| W6 AI | `src/ai/`, `skills/`, `docs/ai_validation.md`, `docs/results/w6_ai.md` | Local Ollama model over the MongoDB MCP server, classifier, validation |
| W7 Story | `slides/`, `docs/architecture.*`, `docs/data_model.md`, `docs/data_sources.md`, `README.md` | Deck, diagrams, data model and data sources docs, README |

## Rules for every agent

1. **Stay in your files.** Write only to the paths your role owns. Read anything. Put results and numbers in `docs/results/<your file>.md`. The lead agent merges them into `findings.md`.
2. **No git.** Do not commit, branch or push. The lead agent commits.
3. **Money.** Only W1 and W2 may run billed Google Cloud work. All Google Cloud calls go through `src/common/gcp.py` (account llamatrn212@gmail.com, project `project-2ca76245-f5c5-4ca6-924`). Dry-run every BigQuery query and set `maximum_bytes_billed`. Log every query in `data/bq_cost_log.csv`. Any Dataproc cluster is created with `--max-idle=30m` and deleted when its jobs finish. No other agent creates VMs, clusters or paid services. They write the scripts and test locally in Docker.
4. **Secrets.** Read keys from `.env`. Never print them, never write them into code or docs.
5. **No invented data.** Every address, number and label comes from a query, a file or a cited source. Every new seed address passes an on-chain check.
6. **Check numbers.** Each query file has a header: the question, the store, how the result is checked, cost or runtime. Save the result under `queries/results/`.
7. **Local services** (Docker, one owner each, others reuse):
   - `ftm-neo4j` on 7474/7687, owned by W3
   - `ftm-atlas` (`mongodb/mongodb-atlas-local`) on 27017, owned by W5. W4 and W6 reuse it. Database `aml`.
   - Redpanda and Spark from `src/streaming/docker-compose.yml`, owned by W4
   - Ollama on 11434, owned by W6
8. **Writing style.** Plain, direct, numbers first, short sentences. No contrastive sentences ("not X but Y", "rather than", "instead of", "unlike"). State things positively.
9. **Contracts between agents.** The data model in `docs/advisor_memo.md` Section 4 is the contract. Field names there are final. W6 exposes `src/ai/agent.py` with `ask(question: str) -> dict(answer, tool_calls, model)` for the dashboard.
