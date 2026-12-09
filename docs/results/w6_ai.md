# W6 AI: local Ollama model over the read-only MongoDB MCP server

Run date 2026-12-08. CPU only (Windows 11, 32 GB RAM). Local stores: MongoDB `ftm-atlas` on 27017 (db `aml`), Neo4j `ftm-neo4j`. No cloud resources used.

**Status:** 100 alerts explained with facts-first v3 (behaviour from the rule, model writes the narrative only), 31 min 55 s of model and tool time. Labels come from the rules (`rule_behaviour()`) and the wallet classifier. The model writes words; code supplies every fact and label.

## Model choice and benchmarks

Same task for each model: one MCP tool round trip ("How many wallets have risk_score >= 0.9?", answer 832). Files: `src/ai/out/bench_*.json`.

| model | generation tok/s | prompt tok/s | one MCP tool round trip | answer |
|---|---|---|---|---|
| qwen2.5:7b | 3.2 | 19.8 | 93 s | 832, correct |
| qwen2.5:3b | 12.0 | 78.4 | 42 s | 832, correct |
| llama3.2:3b | 11.5 | 81.8 | 36 s | 0, wrong |

Choice: `qwen2.5:3b` for batch explanations (correct and 3.7x faster than 7b). The interactive agent reads `OLLAMA_MODEL`.

## Design: facts-first

Free-form tool use with qwen2.5:3b took a median 318 s per alert (4.5 tool calls) and got hops, amounts and incident_id wrong: 0 of 2 explanations had zero errors. A guided mode took about 70 s and still got hops and behaviour wrong. The model was doing data retrieval and copying, the two jobs code does exactly.

Facts-first (`python -m src.ai.explain_alerts`, default mode `facts`):

1. Code calls the MongoDB MCP server through `src/ai/mcp_bridge.py` in a fixed order: `find` the alert in `alerts`, `find` the wallet in `wallet_profiles`, `aggregate` the wallet's incoming edges in `edges_bybit`. The MCP server stays the only data path.
2. Code copies `seed_address`, `incident_id`, `hops`, `path`, `amount_eth_eq`, `first_tainted_ts` from the tool results.
3. Code sets `behaviour` with `rule_behaviour()` on the facts read through MCP and adds the label and its meaning to the facts block. qwen2.5:3b (Ollama `format` JSON schema `{narrative}`, temperature 0) writes a 2–3 sentence `narrative` that states the hop count, amount, first-tainted date, outflow and the label, citing numbers only from the facts block.
4. A pymongo writer upserts `aml.explanations` (`_id` = alert id) with the fields W5's Atlas Search index uses: address, alert_type, category, behaviour, hop, narrative, model, validation, plus alert {tx_hash, source, event_time}, the facts block and every tool call. W5 placeholders are deleted on the first run. Re-runs skip alerts that already have a real explanation.

The free-form tool-calling agent (`src/ai/agent.py`, `python -m src.ai.chat`) stays for interactive Q&A in the dashboard.

## Classifier (`src/ai/classify_wallets.py`, `src/ai/out/classifier_results.json`)

Label: the 51 FBI IC3 Bybit laundering wallets. Graph re-expanded from the exploiter alone, transfers before 2025-02-26 only. 3,057 wallets; held-out test 925 wallets with 11 positives.

| model | precision | recall | ROC AUC | avg precision |
|---|---|---|---|---|
| logistic regression | 0.846 | 1.000 | 1.000 | 1.000 |
| gradient boosting | 1.000 | 1.000 | 1.000 | 1.000 |
| PageRank baseline, precision at 11 | 0.909 | | | |

Hop 2+ only, 5-fold CV (3,016 wallets, 11 positives): logistic regression precision 0.846, recall 1.000; gradient boosting precision 0.909, recall 0.909. Top feature: `log_max_in` (largest single inflow), importance 0.839. Behaviour task (pass_through_conduit from structure only): logistic regression precision 0.838, recall 0.994, ROC AUC 0.986. Phemex: not run (no Phemex edges in data/gold/).

## Explanations and validation (100 alerts, facts-first v3)

100 alerts: the top 100 flagged non-seed Bybit wallets in `aml.alerts`, highest risk first: 74 at hop 1, 26 at hop 2. Stored in `aml.explanations` with `mode: facts`, `model: qwen2.5:3b`, `behaviour_source: rule_behaviour() on the MCP facts`.

AI quality numbers (the label equals the rule by construction, so the narrative and fact checks measure the model):

| metric | value |
|---|---|
| fact fields zero-error (hops, path edges in parquet and Neo4j, path shape, amount, seed, first-tainted time, incident) | 100 of 100 |
| narratives returned as valid JSON | 99 of 100 |
| zero errors on all checks | 99 of 100 |
| numbers cited in narratives | 441 |
| numbers absent from the facts (hallucinated) | 0 (0.0%) |
| narratives whose stated hop count differs from the wallet's hop | 0 |
| behaviour label = rule label | 100 of 100 (by construction) |
| seconds per alert, median / mean / p90 / max | 18.4 / 19.1 / 22.0 / 51.0 |
| MCP tool calls per alert | 3 |

Label counts (rule): pass_through_conduit 50, unclear 41, exit_service 9.

The one failure (`0x0df7cf04…9a26`, GRAPH_HIT) returns unparseable JSON on both runs at temperature 0; its doc carries the facts and the rule label with the narrative "(no narrative returned)".

History on the same model:

| design | seconds per alert (median) | fact fields zero-error | hallucinated numbers | label agreement with rule |
|---|---|---|---|---|
| free-form tool use (agentic) | 318 | 0 of 2 | not measured | 1 of 2 |
| guided (model copies facts) | about 70 | hops wrong | not measured | not measured |
| facts-first v1 (model picks label, free narrative) | 19.1 | 40 of 40 | 17.3% | 57.5%, kappa 0.422 |
| facts-first v2 (model answers rule steps) | 22.0 | 100 of 100 | 0.0% | 17.0%, kappa 0.135 |
| facts-first v3 (rule label, model narrative) | 18.4 | 100 of 100 | 0.0% | 100% by construction |

v2 showed that qwen2.5:3b reads the contract flag correctly (100%) and misreads numeric threshold comparisons (pass-through step 50%, innocent step 17%). v3 moves the label to code.

## Tool calling for the live Q&A demo

The free-form agent (`src/ai/agent.py`, `python -m src.ai.chat`, dashboard page) writes its own MQL through the read-only MCP tools. `skills/ask-it-twice/SKILL.md` holds method guidance only; 7,161 appears in no prompt. Harness: `python -m src.ai.eval_tool_models --models <list> --tries 3` (ask-it-twice 3 tries plus 3 single-tool questions with pass rules, results in `src/ai/out/tool_models.json`).

| model | ask-it-twice (7,161) | single-tool answer time | notes |
|---|---|---|---|
| qwen2.5:3b | 0 of 3 (method-only skill) | 42 s (risk question, 832 correct) | tool calls in the ask runs came back empty; tools-off diagnostic shows malformed pipeline JSON |
| qwen2.5:7b | 0 of 3 (method-only skill) | 93 s (832 correct) | tools-off diagnostic: one object with `$match`/`$group`/`$count` keys, not a pipeline array |
| qwen3:4b | 0 of 1 (1,403.8 s, 1 tool call) | 69.1 s for the first model step alone | writes the right call `count` wallet_profiles `{"features.risk_score": {"$gte": 0.9}}`; generates about 355 tokens per step at 6.9 tok/s because `think: false` and `/no_think` leave the reasoning on (Ollama 0.40.21) |
| qwen3:8b | not run | | qwen3:4b already exceeds 90 s per answer; 8b is about 2x slower per token |

Measurements: `src/ai/out/tool_models_partial.json`, `src/ai/out/ask_it_twice_qwen25.json`, `src/ai/out/ask_no_tools_diag.txt`. The eval run was stopped after the first qwen3:4b answer to stay inside the time box, so the 3 demo questions have no qwen3 pass counts.

Default for the agent: `DEFAULT_MODEL = "qwen2.5:3b"` in `src/ai/agent.py` (fastest correct single-tool answers on this CPU). `OLLAMA_MODEL` in `.env` is set and overrides it; it was left unchanged. For the 7,161 demo, no local model on this CPU writes the pipeline unaided; the demo shows a single-tool question (832) and the MQL on screen.

## RESUME

```
# local stores, resumable (skips alerts already explained)
python -m src.ai.explain_alerts --n 100
python -m src.ai.validate --skip-ask
python -m src.ai.eval_tool_models --models qwen2.5:3b,qwen3:4b --tries 3   # tool-calling models
# same on Atlas (reads MONGODB_URI_READER / MONGODB_URI_WRITER for the cloud)
python infra/with_cloud_env.py python -m src.ai.explain_alerts --n 100
python infra/with_cloud_env.py python -m src.ai.validate --skip-ask
```
