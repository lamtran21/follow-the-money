# Findings log

Running notes from building and exploring the pipeline. Newest entries at the bottom of each section. Numbers are copied from query output and include the query or script that produced them.

## Access and cost

- **F1 (2026-11-15).** The `bigquery-public-data.crypto_ethereum` tables are now exposed as **views**. Table metadata shows `numRows = 0` and no partitioning, but filtering on `block_timestamp` still prunes. Dry-run for COUNT(*) on transactions, Feb 21 – Mar 10 2025: 0.18 GB.
- **F2.** Per-window scan cost (18 days, Feb 21 – Mar 10 2025, dry-run):
  | table | columns | GB |
  |---|---|---|
  | traces | from, to, value, status, call_type, block_timestamp | 19.3 |
  | traces | + transaction_hash, trace_type | 29.9 |
  | token_transfers | token, from, to, value, tx hash, log_index, ts | 10.3 |
  | transactions | from, to, value, receipt_status, ts | 3.1 |
  
  So one full pass over the window's value flows costs about 30 GB, about 3% of the 1 TiB/month free tier. Avoiding `transaction_hash` on traces saves about 10 GB per pass.
- **F3.** Application Default Credentials on the dev machine belong to a different Google account than the project account. The pipeline gets explicit tokens for llamatrn212@gmail.com instead of using ADC.

## Labels

- **F4.** Seed sources pulled 2026-11-15:
  - FBI IC3 PSA I-022625-PSA: 51 ETH addresses.
  - OFAC SDN ETH mirror (0xB10C): 123 lines.
  - ScamSniffer blacklist: 2,530 addresses.
  
  The Bybit exploiter address 0x47666fab…86e2 is **not** in the FBI list. The FBI list names laundering wallets, not the first-hop exploiter.
- **F5 (on-chain check of the exploiter seed).** `src/labels/verify_exploiter.sql` (1.35 GB billed). At **2025-02-21 14:16:11 UTC**, Bybit's cold wallet `0x1db92e2e…dfcf4` sent the exploiter `0x47666fab…86e2`, in one transaction:
  - **401,346.8 ETH** (internal trace, *not* visible in `transactions.value`)
  - **90,375.5 stETH**
  - **15,000 cmETH**
  - **8,000 mETH**
  
  This matches public reporting of the ~$1.5B theft, so the seed is confirmed.

## Data quality

- **F6 (spam tokens / address poisoning).** In the same day the exploiter address received at least 12 unrelated tokens from strangers, e.g. 1.86×10^10 units of an unknown token from `0x8561…ab72` (raw 18-decimal units). A famous address attracts spam airdrops within hours. Spam token contracts can also emit fake `Transfer` events *from* any address. **Decision:** follow token flows only for a whitelist of real assets (WETH, USDT, USDC, DAI, stETH, wstETH, mETH, cmETH) plus native ETH from traces. Without this, hop-1 would fill with junk.

## Hop expansion (Bybit window, 2025-02-21 to 2025-03-10)

- **F7 (hop 1).** `src/batch/sql/hop1.sql`, 41.1 GB billed. Hop-1 edges by seed source:

  | seed source | edges | active seeds | receivers | ETH-eq sent | stablecoin USD sent |
  |---|---|---|---|---|---|
  | FBI Bybit list (51 seeds) | 4,413 | 51 | 2,407 | 808,888 | 0 |
  | Bybit exploiter (1 seed) | 62 | 1 | 57 | 514,994 | 0 |
  | OFAC SDN | 64 | 11 of 123 | 18 | 30 | $2.51M |
  | ScamSniffer | 8 | 8 of 2,530 | 6 | 2.6 | $2 |

  - The exploiter's 514,994 ETH-eq out ≈ the 514,722 ETH-eq it received (F5), so the edge definition conserves value.
  - FBI totals are higher than the theft because funds move *between* FBI wallets and get counted again.
  - Most ScamSniffer and OFAC seeds were dormant in this window. The case study runs on the Bybit seeds; the other labels matter more for the live stream.
- **F8 (hubs).** 4 hop-1 wallets exceed the 500-distinct-receiver hub threshold. All 4 come from OFAC/scam seeds, none from Bybit:
  - the WETH contract (28.6k receivers)
  - `0x28c6…1d60`, which looks like a major exchange hot wallet (57.8k receivers)
  - `0xf89d…aa40` (63.2k receivers)
  - `0xa7ca…b22a` (14.9k receivers)
  
  The Bybit launderers did **not** pass through high-degree hubs within 2 hops. They used thousands of low-degree throwaway wallets.
- **F9 (degree pruning is not enough; contracts must be terminal).** Before contract pruning, Bybit hop 2 carried 887k ETH-eq + $96.9M in stablecoins, more than was stolen. The top hop-2 senders were contracts with fewer than 500 receivers that mix tainted and unrelated volume:
  - a vanity-address solver/MEV contract `0x6bb0000…0000`: received 75k ETH-eq tainted, sent 161k ETH + $33M
  - two contracts that look like mETH protocol contracts
  - an aggregator with 307 receivers
  
  Laundering EOAs instead show **out/in ≈ 1.0**, e.g. `0x36ed…94cb`: 10,000 ETH in, 10,000 ETH out, 1 receiver. **Fix:** tag contracts via `crypto_ethereum.contracts` (4.95 GB) and do not expand through them. 318 of 10,846 subgraph nodes are contracts. Taint "haircutting" by value is still to do.
- **F10 (ask it twice: agrees).** Distinct non-seed wallets within 2 hops of the Bybit seeds, time-respecting, hub- and contract-pruned:

  | method | total | hop 1 | hop 2 |
  |---|---|---|---|
  | BigQuery SQL, staged joins (`subgraph.sql`) | **7,161** | 2,372 | 4,789 |
  | DuckDB recursive path walk over raw edges (`src/eda/ask_twice_duckdb.py`) | **7,161** | 2,372 | 4,789 |

  The two methods share the same extraction but use different traversal logic. Neo4j Cypher is the planned third method.
- **Cost so far:** see `data/bq_cost_log.csv`, about 116 GB billed at that point; 127 GB after population EDA.

## Population EDA (all Ethereum, 2025-02-21 to 2025-03-10; `src/eda/sql_population.py`, about 10 GB billed)

- **F11 (shape).**
  - Transactions: 22.6M top-level, about 1.26M per day (range 1.10–1.40M).
  - Senders: 4.6M distinct sending addresses and 3.0M distinct receivers.
  - Token transfers: 37.8M.
- **F12 (odd values).**
  - **53.4%** of transactions move zero ETH (token calls, approvals, contract interactions).
  - **1.66%** fail (`receipt_status = 0`).
  - 7.3% of value-bearing transactions move less than 10^-9 ETH: dust and address-poisoning spam.
  - Of token transfers, **64% involve one of 48,385 non-whitelisted tokens.** The 8 whitelisted assets account for the other 36%.
  - 67% of value-bearing transactions are between 0.001 and 1 ETH. Only 6,036 move 1,000 ETH or more.
- **F13 (heavy tails).**
  - **73% of senders have out-degree 1** and **86% of receivers have in-degree 1**.
  - Max in-degree is 802k (the USDT contract) and max out-degree 154k.
  - 579 addresses have in-degree ≥ 1,000: token contracts, DEX routers, exchange wallets.
  - These hubs are why hop expansion must prune.

## Subgraph EDA (`src/eda/subgraph_eda.py`, DuckDB over Parquet)

- **F14 (bug caught).** DuckDB read `TIMESTAMP '…+00'` in local time (UTC−6), which shifted "hours since hack" by 6 h. Fixed with `SET TimeZone='UTC'` and `TIMESTAMPTZ`. The ask-it-twice count did not change (7,161).
- **F15 (fan-out is days, not hours: contradicts our prior).** Cumulative Bybit-lineage wallets reached after the exploit (14:16 UTC Feb 21):

  | time after exploit | wallets reached |
  |---|---|
  | 1 h | 3 |
  | 6 h | 5 |
  | 24 h | 79 |
  | 72 h | 1,639 |
  | 7 d | 5,266 |
  | 18 d | 7,161 |

  - The exploiter moved 503k ETH-eq to 42 FBI-listed wallets on day 0.
  - Those wallets then released funds steadily for 11 days, about 110–750 transfers per day, ending Mar 3.
  - So the *seeds* act as a reservoir. Hours-scale speed only appears one level down (F16).
- **F16 (pass-through signature).** Among the 2,368 hop-1 EOAs that received Bybit funds:
  - all 2,368 forwarded funds within the window
  - **median dwell 0.08 h (about 5 min)**, p90 0.5 h
  - **91.7% forwarded 95–105% of what they received** (median out/in = 1.000)
  
  The 4 contract hop-1 nodes have median out/in ≈ 3.0, i.e. they mix in unrelated volume. Out/in ≈ 1 with a dwell of minutes is a strong, cheap streaming feature.
- **F17 (concentration).** Of the tainted ETH-eq received at hop 1:
  - the top 1 wallet got 12%
  - the top 24 wallets got 33%
  - the top 500 wallets got 65.5%
  
  Common ETH amounts were 61, 51, 40, 62, 63, 31 ETH plus 49 transfers of exactly 10,000 ETH. These look like deliberate fixed-size chunks.
- **F18 (exits).** Bybit-lineage hop-2 funds went:
  - 477k ETH-eq to 4,937 EOAs
  - 46.9k ETH-eq to 45 contracts
  
  The top contract destination `0xd37b…7146` (23.1k ETH-eq, 103 senders) matches the public explorer label for the **THORChain router**. That fits public reporting that the funds were bridged to BTC via THORChain. Others look like DEX aggregators and a cross-chain router. **These labels come from public explorers and are not yet verified in-pipeline**; adding a service-label table is a to-do.

## Graph scoring (`src/graph/score_graph.py`, NetworkX stand-in for Neo4j)

- **F19 (equal restart weights are wrong).** Personalized PageRank with equal restart mass per seed ranked endpoints of 2-ETH OFAC/scam seeds above every Bybit wallet. Endpoints such as an apparent exchange hot wallet also ranked as "conduits". **Fix:**
  - restart mass = severity × ETH-eq the seed sent
  - a conduit must pass funds on (non-seed, EOA, out-degree > 0)
- **F20 (conduits).** The graph has 7,671 nodes and 9,590 aggregated edges.
  - Top conduits are Bybit hop-1 EOAs, e.g. `0x8b62…1ca1` (6,464 ETH in / 6,274 out, 5 receivers) and `0x36ed…94cb` (10,000 in / 10,000 out, 1 receiver).
  - Propagated risk is concentrated: the top 10 non-seed wallets hold 14.0% of it, the top 100 hold 30.6%, and the top 500 (7% of nodes) hold 48.5%.
  - Watchlist: 7,671 rows, 832 with risk ≥ 0.9, written to `data/parquet/watchlist.parquet` in the schema the streaming job expects.
  - Caveat: stablecoins are converted at a **fixed** $2,500/ETH. Daily prices are a to-do.

## Framing evidence

- **F21 (lists miss the downstream wallets).** Of the 7,161 wallets within 2 hops of the Bybit seeds, **0** appear on any of our label lists (FBI, OFAC, ScamSniffer). Hop-1 wallets outside the lists received 627,837 ETH-eq. Exact-match screening against the published lists would flag none of them. (DuckDB over `subgraph_edges.parquet` and `seeds.parquet`.)

## Streaming (local test; `src/streaming/`, built by a parallel agent, outputs re-checked)

- **F22 (end-to-end on synthetic replay).** Redpanda → Spark Structured Streaming (broadcast join to a watchlist) → Parquet alerts ran in Docker (Spark `local[*]` in the `apache/spark:3.5.3-python3` container). Alert counts equalled the expected count in all three runs:

  | run | edges | alerts got / expected |
  |---|---|---|
  | 120× speed | 5,040 | 207 / 207 |
  | unpaced | 200,040 | 8,829 / 8,829 |
  | 1× speed | 2,500 | 105 / 105 |

  - **Latency** (1× run; event to micro-batch, excluding the Parquet write): p50 1.15 s, p95 1.99 s, max 2.5 s. Re-computed from `data/stream/alerts`.
  - **Throughput:** about 13.5k edges/s per query (4 queries sharing local cores).
  - **Not run:** the MongoDB sink (no URI), and the live Alchemy listener (no key; only tested offline).
  - **Native Windows Spark fails** with a loopback SocketException, so Spark runs in Docker.
  - **Gotcha:** with `startingOffsets=latest`, rows sent before Spark's first batch are skipped (52k of 200k in one run). Use `earliest` for replays.
