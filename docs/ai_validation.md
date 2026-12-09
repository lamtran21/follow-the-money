# AI step validation

Model: `qwen2.5:3b` on CPU through Ollama. Mode: `facts` (facts-first: code reads the facts through `mongodb-mcp-server --readOnly` and copies them into the output; the model writes `behaviour` and `narrative`). Run 2026-12-09 02:56 UTC by `python -m src.ai.validate`.

## Summary

| metric | value |
|---|---|
| explanations checked | 100 |
| zero errors on all checks | 99 of 100 (99.0%) |
| zero errors on fact fields (narrative excluded) | 99 of 100 (99.0%) |
| numbers cited in narratives | 441 |
| numbers absent from the facts (hallucinated) | 0 (0.0%) |
| narratives with at least one hallucinated number | 0 of 100 |
| behaviour agreement with rule label | 100.0% (kappa 1.000) |
| seconds per alert, median / mean / p90 / max | 18.4 / 19.1 / 22.0 / 51.0 |
| MCP tool calls per alert, median | 3 |

## (a) Fact check

Neo4j: reachable at bolt://localhost:7687.

Checks: `hops` equals the wallet's min hop (wallet_profiles.features.hop); each consecutive path pair is an edge in subgraph_edges.parquet and a SENT edge in Neo4j; the path starts at `seed_address`, ends at the flagged wallet and has `hops` edges; `amount_eth_eq` within 1% of features.eth_eq_in; `seed_address` is a Bybit seed in seeds.parquet; `first_tainted_ts` within 60 s of features.first_in_ts; `incident_id` names Bybit; the model JSON parses; `narrative_numbers`: every number in the narrative appears in the facts block (within 1%, or equal after rounding to 2 decimals; timestamps count as their year, month, day, hour, minute and second; addresses are skipped).

| field | checked | errors | error share |
|---|---|---|---|
| hops | 100 | 0 | 0.0% |
| path_edges_parquet | 100 | 0 | 0.0% |
| path_edges_neo4j | 100 | 0 | 0.0% |
| path_shape | 100 | 0 | 0.0% |
| amount_eth_eq | 100 | 0 | 0.0% |
| seed_in_labels | 100 | 0 | 0.0% |
| first_tainted_ts | 100 | 0 | 0.0% |
| incident_id | 100 | 0 | 0.0% |
| parse | 100 | 1 | 1.0% |
| narrative_numbers | 100 | 0 | 0.0% |
| narrative_hop | 100 | 0 | 0.0% |

Error count per explanation:

| errors | explanations |
|---|---|
| 0 | 99 |
| 1 | 1 |

## (b) Behaviour label

In facts-first mode code sets `behaviour` from `rule_behaviour()` (`src/ai/prompts.py`, thresholds in `skills/aml-alert-triage/SKILL.md`) on the facts read through MCP. Labels come from the rules and from the wallet classifier (`src/ai/classify_wallets.py`); the model writes the narrative only. Stored label equals the rule label on 100% of 100 explanations (by construction).

Label counts:

| behaviour | explanations |
|---|---|
| pass_through_conduit | 50 |
| unclear | 41 |
| exit_service | 9 |

## (c) Tool-calling models for the live Q&A

Free-form agent (`src/ai/agent.py`) over the read-only MCP tools, temperature 0. Ask-it-twice uses the method-only skill; 7,161 appears in no prompt.

| model | ask-it-twice tries | returned 7,161 | seconds per answer | MQL written |
|---|---|---|---|---|
| qwen2.5:3b | 3 | 0 | 95.1, 18.0, 17.7 | none executed (empty tool calls; tools-off diagnostic shows malformed pipeline JSON) |
| qwen2.5:7b | 3 | 0 | 116.4, 59.6, 62.8 | none executed (tools-off diagnostic: `$match`/`$group`/`$count` in one object) |
| qwen3:4b | 1 | 0 | 1,403.8 | 1 tool call; run stopped at the time box |
| qwen3:8b | 0 | not run | | qwen3:4b already exceeds 90 s per answer |

Single-tool question "How many wallets have risk_score >= 0.9?" (truth 832): qwen2.5:3b 42 s correct, qwen2.5:7b 93 s correct (`src/ai/out/bench_*.json`); qwen3:4b wrote `count` wallet_profiles `{"features.risk_score": {"$gte": 0.9}}` and spent 69.1 s on that first step (353 tokens at 6.9 tok/s; `think: false` and `/no_think` leave its reasoning on in Ollama 0.40.21). Agent default: qwen2.5:3b (`DEFAULT_MODEL` in `src/ai/agent.py`; `OLLAMA_MODEL` overrides).
