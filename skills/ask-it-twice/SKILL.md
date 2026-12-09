---
name: ask-it-twice
description: Recompute the project's key count (distinct non-seed wallets within 2 hops of the Bybit seeds) in MQL through the read-only MongoDB MCP tools, and report the exact query. Use when asked to verify a count against another method.
---

# Ask it twice: the 2-hop wallet count in MQL

**Used by:** `src/ai/validate.py` part (d), and the terminal demo `python -m src.ai.chat`.
**Check:** `src/ai/validate.py` compares the model's answer with the count from BigQuery SQL, DuckDB, Spark SQL and Neo4j Cypher. The expected number is kept in the validator only, so the model computes it from the data.

## Facts the query needs

- `aml.edges_bybit` holds every kept transfer of the Bybit hop expansion. It is already time-respecting and pruned (no expansion through contracts or hubs). Fields: `from`, `to`, `hop` (1 or 2).
- The Bybit seeds are the documents in `aml.wallet_profiles` with `is_bybit_seed: true`. `_id` is the address.
- Seeds also receive funds (the exploiter paid other seed wallets), so the count must exclude seeds.

## Method

1. Use `aggregate` on `edges_bybit`. A `find` with a limit returns a sample and gives no count.
2. Exclude receivers that are Bybit seeds (join `to` to `wallet_profiles._id` and keep documents where `is_bybit_seed` is not true).
3. Count distinct receivers (`to`): group by `to`, then count the groups.
4. Report the number returned by the tool and paste the pipeline you ran. Never adjust the number by hand.

## Rule

Cite only the number the tool returned.
