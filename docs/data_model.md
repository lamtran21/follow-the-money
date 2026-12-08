# Data model

The contract between all build agents is `docs/advisor_memo.md` Section 4. Field names here match it. Every store joins on the wallet `address` (lowercase hex).

## Layers

| Layer | What it does | Physical location |
|---|---|---|
| **Bronze** (raw, append-only) | Exact copy of the extracted rows. The only filters are the cost filters: value-bearing transfers, `status = 1`, and the 8-token whitelist. Label and price files are kept as pulled, with the pull date. | `gs://<bucket>/bronze/eth_value_edges/month=2025-0{1,2,3}/*.parquet`; `bronze/contracts/`; `bronze/labels/{fbi,ofac,scamsniffer,incidents}/`; `bronze/prices/`; `bronze/stream_archive/dt=.../` (every Kafka message Spark read); Kafka topics `eth.transfers`, `eth.transfers.replay` |
| **Silver** (clean, conformed) | Dedupe on `edge_id`. Drop dust (< 1e-9 ETH) and zero values. Normalize amounts to human units. Add ETH-equivalent and USD from daily prices. Tag contracts. Build effective-dated labels with incident IDs. Compute per-address degree stats. | `gs://<bucket>/silver/transfers/block_date=.../`, `silver/addresses/`, `silver/labels/`, `silver/prices_daily/` |
| **Gold** (analysis-ready) | Time-respecting hop edges per incident, with hubs (> 500 distinct receivers) and contracts as terminal nodes. Wallet features (dwell, out/in, taint). PageRank risk. Watchlist. Alerts. Explanations. Backtest tables. | `gs://<bucket>/gold/hop_edges/`, `gold/wallet_features/`, `gold/watchlist/`, `gold/alerts/`, `gold/backtest/`; Neo4j Aura; MongoDB Atlas `aml.*`; BigQuery dataset `aml_gold` as external tables over gold Parquet |

## Objects: grain, key, fields

| Object | Layer / store | Grain | Key | Main fields |
|---|---|---|---|---|
| `bronze/eth_value_edges` | bronze, GCS Parquet | one extracted trace or token-transfer row | none enforced (raw) | source columns as exported, `source_table`, `month` |
| `silver/transfers` | silver, GCS Parquet | one value transfer | `edge_id` = `tx_hash + ':' + (trace_address or 'log' + log_index)` | `ts`, `block_number`, `from`, `to`, `asset`, `symbol`, `amount`, `eth_eq`, `usd`, `source_table`, `block_date` |
| `silver/addresses` | silver, GCS Parquet | one address in the window | `address` | `is_contract`, `out_deg`, `in_deg`, `n_receivers`, `first_seen`, `last_seen`, `eth_eq_in`, `eth_eq_out` |
| `silver/labels` | silver, GCS Parquet | one address per source | (`address`, `source`) | `category`, `incident_id`, `published_at`, `effective_from`, `effective_to`, `source_url` |
| `silver/prices_daily` | silver, GCS Parquet | one asset per day | (`date`, `symbol`) | `usd` |
| `gold/hop_edges` | gold, GCS Parquet | one transfer kept in an expansion | (`edge_id`, `incident_id`) | `hop`, `first_tainted_ts` of the sender, `from`, `to`, `eth_eq` |
| `gold/wallet_features` | gold, GCS Parquet | one wallet per incident | (`address`, `incident_id`) | `hop_min`, `first_tainted_ts`, `dwell_min`, `out_in`, `taint_eth_eq`, `ppr`, `risk_score`, `is_listed` |
| `gold/watchlist` | gold, GCS Parquet | one wallet | `address` | `risk_score` (max over incidents), `hop`, `category`, `incident_id`, `watchlist_version` |
| Neo4j `(:Wallet)` | gold, Neo4j Aura | one wallet | `address` (unique constraint) | `is_contract`, `hop_min`, `risk`, `ppr`; extra labels `:Seed`, `:Exit` |
| Neo4j `(:Incident)` | gold, Neo4j Aura | one incident | `id` | `name`, `date` |
| Neo4j `[:SENT]` | gold, Neo4j Aura | one (from, to, incident) pair | (`from`, `to`, `incident`) | `eth_eq`, `n`, `first_ts`, `last_ts`, `hop` |
| Neo4j `[:PART_OF]` | gold, Neo4j Aura | one seed to incident link | (`seed`, `incident`) | `source` |
| Atlas `aml.alerts` | gold, MongoDB Atlas | one alert | unique (`tx_hash`, `address`, `alert_type`) | `alert_type` (`LIST_HIT`, `GRAPH_HIT`, `PASS_THROUGH`), `source` (`live` / `replay`), `event_time`, `latency_s`, embedded watchlist snapshot; TTL index 14 days |
| Atlas `aml.wallet_profiles` | gold, MongoDB Atlas | one wallet | `_id` = `address` | features, `incidents` array, top 3 paths from Neo4j as embedded arrays; top 50k wallets by risk plus all hop-1 wallets |
| Atlas `aml.edges_bybit` | gold, MongoDB Atlas | one gold hop edge, Bybit only (about 13k docs) | `_id` = `edge_id` | `from`, `to`, `hop`, `ts`, `eth_eq` |
| Atlas `aml.explanations` | gold, MongoDB Atlas | one explanation | `_id` = alert key | model JSON (below), `model`, validation results |
| Kafka `eth.transfers`, `eth.transfers.replay` | bronze, Redpanda | one transfer | message key = `tx_hash` | edge schema from `src/streaming/edge_schema.py`: `tx_hash`, `block_timestamp`, `block_number`, `from_address`, `to_address`, `asset`, `asset_symbol`, `amount`, `source_table` |

## Explanation schema (AI step)

The local model (`qwen2.5:7b` in Ollama) reads Atlas through the MongoDB MCP server with a read-only user and returns:

```json
{"alert_id": "...", "seed_address": "0x...", "incident_id": "bybit", "hops": 1,
 "path": ["0x...", "0x..."], "amount_eth_eq": 0.0, "first_tainted_ts": "...",
 "behaviour": "pass_through_conduit | consolidator | exit_service | likely_innocent_recipient | unclear",
 "narrative": "...", "confidence": 0.0}
```

`src/ai/validate.py` checks each one: every consecutive pair in `path` is a `SENT` edge in Neo4j; `hops` equals `hop_min` in gold; `amount_eth_eq` is within 1% of gold; `seed_address` is in silver labels.

## Keys and joins

- **Transfer identity.** `edge_id` makes each transfer unique across traces and token logs. Kafka keys on `tx_hash`; the alert key adds `address` and `alert_type`.
- **Wallet identity.** `address` joins silver, gold, Neo4j, Atlas and the watchlist broadcast in Spark Streaming.
- **Incident scope.** `incident_id` scopes hop edges, features and `SENT` relationships, so one wallet can carry separate taint for Bybit and Phemex.
- **Time.** `first_tainted_ts` enforces time order in the hop walk: a transfer extends taint only when `ts >= first_tainted_ts` of its sender.

## Size caps

| Store | Cap | Rule |
|---|---|---|
| Neo4j AuraDB Free | 200k nodes, 400k relationships | Gold graph capped at 150k nodes and 350k relationships. Hop 3 loads only wallets with 1 ETH-eq or more of taint if needed. Loaded: `[[neo4j_nodes]]` nodes, `[[neo4j_rels]]` relationships. |
| MongoDB Atlas M0 | 512 MB | Capped at 300 MB: profiles limited as above, alerts expire after 14 days. |
