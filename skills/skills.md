# Skills index

Skills are the written instructions given to the agents in this project. Each skill states when it applies, the steps, the output and how the output is checked. The build agents' rulebook is `docs/agent_instructions.md`.

| skill | when it applies | files it reads | files it writes | executable copy |
|---|---|---|---|---|
| `aml-alert-triage/SKILL.md` | Explaining one alert or answering "why was this wallet flagged?" | `aml.wallet_profiles`, `aml.edges_bybit`, `aml.alerts` (through MCP, read-only) | `aml.explanations` (through `src/ai/explain_alerts.py`, writer connection) | `FACTS_SYSTEM`, `gather_facts()`, `explain_facts()` in `src/ai/explain_alerts.py`; `rule_behaviour()` in `src/ai/prompts.py` sets the label |
| `ask-it-twice/SKILL.md` | Verifying the 2-hop wallet count, or any count, with a second method (method guidance only; the expected number stays in the validator) | `aml.edges_bybit`, `aml.wallet_profiles` (through MCP) | nothing; the query is logged in `docs/ai_validation.md` | appended to `SYSTEM_CHAT` in `src/ai/validate.py` part (d) |
| `mcp/mongodb-mcp.example.json` | Any MCP client that needs the project database | `.env` → `MONGODB_URI_READER` | nothing (server runs `--readOnly`) | started by `src/ai/mcp_bridge.py` |

## Controls on the AI step

1. **Read-only tools.** The MCP server runs with `--readOnly`. The bridge exposes 5 of its 20 tools (find, aggregate, count, collection-schema, list-collections) and pins the database to `aml`.
2. **Separate writer.** Only `explain_alerts.py` and `validate.py` write, through pymongo with `MONGODB_URI_WRITER`.
3. **Structured output, facts by code.** Code copies the fact fields from the MCP results. Code sets the behaviour label with `rule_behaviour()`. The model call uses Ollama `format` with a JSON schema and fills only `narrative`.
4. **Cite only tool numbers.** Stated in both system prompts; enforced after the fact by the fact check and the narrative number check in `src/ai/validate.py`.
5. **Every tool call is logged.** `ask()` returns all tool calls; `explain_alerts.py` stores them in each explanation and in `src/ai/out/explain_log.jsonl`.
6. **Local model.** Ollama on `OLLAMA_HOST` (default `http://localhost:11434`), model `OLLAMA_MODEL`. No data leaves the machine.
