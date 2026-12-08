---
name: ask-it-twice
description: Recompute the project's key number (7,161 distinct non-seed wallets within 2 hops of the Bybit seeds) in MQL through the read-only MongoDB MCP tools, and report the exact query. Use when asked to verify a count against another method.
---

# Ask it twice: the 7,161 number in MQL

**Used by:** `src/ai/validate.py` part (d), and the terminal demo `python -m src.ai.chat`.
**Expected answer:** 7,161 distinct non-seed wallets within 2 hops of the Bybit seeds, Feb 21 – Mar 10 2025. BigQuery SQL, DuckDB recursive walk, Spark SQL, Neo4j Cypher and MQL must agree.

## Facts the query needs

- `aml.edges_bybit` holds every kept transfer of the Bybit hop expansion. It is already time-respecting and pruned (no expansion through contracts or hubs). `hop` is 1 or 2.
- The Bybit seeds are the 52 documents in `aml.wallet_profiles` with `is_bybit_seed: true` (51 FBI wallets and the exploiter).
- Seeds also receive funds (the exploiter paid the FBI wallets), so the count must exclude seeds.

## Steps

1. `count` wallet_profiles `{"is_bybit_seed": true}`. Expect 52.
2. `aggregate` on edges_bybit:

```json
[
  {"$lookup": {"from": "wallet_profiles", "localField": "to", "foreignField": "_id", "as": "w"}},
  {"$match": {"w.is_bybit_seed": {"$ne": true}}},
  {"$group": {"_id": "$to"}},
  {"$count": "wallets"}
]
```

   A `$graphLookup` from the seeds over edges_bybit (`connectFromField: "to"`, `connectToField: "from"`, `maxDepth: 1`) gives the same set.
3. Report the number returned by the tool and paste the pipeline. If it differs from 7,161, report both numbers and the reason. Never adjust the number by hand.

## Rule

Cite only the number the tool returned.
