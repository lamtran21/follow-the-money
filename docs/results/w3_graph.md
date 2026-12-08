# W3 Graph results: Neo4j load, PageRank, paths, Cypher ask-it-twice

All numbers below come from runs on 2026-12-08 against the local Docker container `ftm-neo4j`.
Input: `data/parquet/subgraph_edges.parquet` (12,943 transfers, Bybit window Feb 21 to Mar 10 2025).

## Environment

| Item | Value |
|---|---|
| Container | `ftm-neo4j`, image `neo4j:5` = Neo4j 5.26.34, `NEO4J_PLUGINS='["graph-data-science"]'` = GDS 2.13.15, ports 7474/7687, volume `ftm-neo4j-data`, heap 2 GB |
| Credentials | `.env` had no Neo4j values, so W3 wrote `NEO4J_URI=bolt://localhost:7687`, `NEO4J_USER`, `NEO4J_PASSWORD` (random). No other keys were touched |
| Python | `neo4j` driver 6.4.1, `graphdatascience` 2.5 (installed with `pip install neo4j graphdatascience`) |
| Cloud | none created. Cost: $0 |

Start command:

```
docker run -d --name ftm-neo4j -p 7474:7474 -p 7687:7687 -e NEO4J_AUTH=neo4j/<NEO4J_PASSWORD> \
  -e NEO4J_PLUGINS='["graph-data-science"]' -e NEO4J_dbms_security_procedures_unrestricted='gds.*' \
  -e NEO4J_server_memory_heap_max__size=2G -v ftm-neo4j-data:/data neo4j:5
```

## 1. Load (`src/graph/load_neo4j.py`)

```
python src/graph/load_neo4j.py --wipe      # clean load
python src/graph/load_neo4j.py             # re-run: same counts (MERGE, idempotent)
python src/graph/load_neo4j.py --dry-run   # counts and cap check only
```

| Object | Count |
|---|---|
| `:Wallet` | 7,671 (56 contracts) |
| `:Seed` (extra label) | 71 (52 Bybit: 1 exploiter + 51 FBI; the rest OFAC SDN and ScamSniffer seeds present in the subgraph) |
| `:Exit` (extra label, from W2's `data/labels/exits.csv`, 56 rows) | 7 in the graph (THORChain Router v4.1.1, 1inch, LI.FI, CoW, Uniswap Universal Router, Binance 14, Bybit Hot Wallet) |
| `:Incident` | 3 (`bybit`, `ofac_sdn`, `scamsniffer`) |
| **Nodes total** | **7,674** |
| `[:SENT]` aggregated per (from, to, incident) | 9,590 (bybit 9,132, scamsniffer 429, ofac_sdn 29) |
| `[:PART_OF]` | 71 |
| **Relationships total** | **9,661** |

- 9,590 SENT edges equals the 9,590 aggregated edges of F20. No (from, to) pair spans two incidents.
- Cap check: 7,674 / 200,000 nodes and 9,661 / 400,000 rels (3.8% and 2.4% of AuraDB Free). With `--max-nodes 5000` the script stops with `refusing to load: above cap ... Re-run with --prune.` `--prune` applies memo Section 3 (hop >= 3 edges kept only into wallets with >= 1 ETH-eq taint). The current input has no hop 3, so pruning removes 0 edges.
- Incident per edge: an `incident_id` column is used when present (W1 gold). The current file has `bybit_lineage`: true gives `bybit`, false gives the list of the seed that starts the lineage. A file with neither column loads as `--incident-id` (default `bybit`).
- ETH-eq: `eth_eq` column when present; else ETH-like amounts as is and stablecoins at a fixed $2,500/ETH (same rule as `score_graph.py`).
- Runtime: clean load 7.1 s, re-run 4.0 s (nodes 1.1 s, SENT 1.1 s, PART_OF 0.2 s). The first version had an index on `SENT.incident`. MERGE seeked that index (3 distinct values over 9k rels) and the SENT step took 71 s. The index is now dropped.

## 2. Personalized PageRank (`src/graph/pagerank_gds.py`)

```
python src/graph/pagerank_gds.py --mode compare    # GDS + NetworkX, writes GDS scores, top-20 overlap
python src/graph/pagerank_gds.py --mode gds | networkx | aura
```

- Restart weight per seed (F19) = severity x ETH-eq the seed sent (hack_proceeds 1.0, sanctions 1.0, scam 0.5, floor 1e-3). 71 seeds, total bias 1,324,919.1; the largest seed (the exploiter) holds 38.9%.
- Edge weight = SENT.eth_eq summed per (from, to). Damping 0.85, max 200 iterations, tolerance 1e-10.
- **Per-node restart weights in GDS.** GDS 2.13 accepts plain node ids in `sourceNodes`. `[node, bias]` pairs fail with `Failed to parse sourceNodes as a List of node IDs`. Mode `gds` therefore uses a Cypher projection with one virtual restart node R (it exists only in the in-memory graph) and an edge R -> seed with weight = bias for each seed. PageRank runs with `sourceNodes: [R]`. Every restart lands on R and moves to the seeds in proportion to bias in one step, so the wallet scores equal a(1-a)(I-aP)^-1 p, the PPR with restart vector p times one constant. R is removed and the scores renormalised. Projection: 7,672 nodes, 9,661 rels (9,590 + 71 restart edges).
- Written to every `:Wallet`: `ppr` (share of total PageRank, sums to 1.0), `risk` (1.0 for seeds; percentile rank of ppr among non-seeds), `ppr_method`. 832 wallets have risk >= 0.9 (F20 also reports 832).
- Export: `data/gold/graph_scores.parquet`, top 1,000 by ppr (53 seeds, 626 conduits), columns rank, address, ppr, risk, is_seed, is_conduit, is_contract, hop_min, out_degree, eth_eq_out, method.
- Runtime: GDS projection + PageRank 1.0 to 1.9 s; NetworkX 1.5 to 2.2 s; write-back 0.6 to 0.7 s; whole compare run 9.4 s.

**GDS vs NetworkX**

| Comparison | Non-seed top 20 overlap | Conduit top 20 overlap | Same rank position | Spearman (7,671 nodes) | Max abs ppr diff |
|---|---|---|---|---|---|
| GDS vs NetworkX on the Neo4j graph | 20/20 | 20/20 | 20/20 | 0.99992 | 2.9e-08 |
| GDS vs `score_graph.py` (`data/parquet/watchlist.parquet`) | 20/20 | 20/20 | 20/20 | 0.99992 | 2.9e-08 |

Spearman sits below 1 from ties and convergence noise among the smallest scores. The top conduit is `0x8b62…1ca1` (ppr 0.00354, 6,464 ETH-eq in, 6,274 out, 5 receivers), the same wallet F20 names. All 20 top conduits are hop-1 EOAs (`queries/results/q5_top20_conduits.csv`).

**Aura Graph Analytics (mode `aura`).** Written, not run: `.env` has no `AURA_CLIENT_ID` / `AURA_CLIENT_SECRET`, and the script stops with that message. The path opens a `GdsSessions` session (2 GB, 30 min TTL) attached to the AuraDB instance in `NEO4J_URI`, projects with `gds.graph.project.remote` (SENT summed per pair), streams `pageRank` with `[nodeId, bias]` source pairs, maps ids back to addresses, writes `ppr` / `risk` through the driver and deletes the session. If the session's GDS version rejects bias pairs, `--mode networkx` gives the same scores (table above) and writes them back to AuraDB.

## 3. Q5 queries (`queries/q5_pagerank_paths.cypher`, runner `src/graph/run_cypher_queries.py`)

```
python src/graph/run_cypher_queries.py     # 13 blocks -> queries/results/q5_<name>.csv + q5_summary.json
```

Parameters come from files: exploiter `0x4766…86e2` (seeds.parquet, source `public_reporting_onchain_verified`), THORChain router `0xd37b…7146` (row 1 of `data/eda/hop2_top_contract_dest.csv`; W2's exits.csv labels it "THORChain Router v4.1.1"). Whole run 7.2 s; every block 0.02 to 1.1 s.

| Block | Result |
|---|---|
| `top20_conduits` | 20 hop-1 EOAs, ppr 0.00354 down to 0.00107 |
| `shortest_path_thorchain` | 3 hops: exploiter -> FBI wallet `0xbca0…4a39` -> `0x54ac…bfba2` -> router; 10,000 / 568.86 / 4,028.3 ETH-eq; widest of the time-respecting shortest paths. 3/3 edges found in `subgraph_edges.parquet` |
| `all_shortest_paths_thorchain_count` | 155 shortest paths of 3 hops, 135 time-respecting, through 34 first-hop and 103 second-hop wallets |
| `path_exploiter_fbi_hop2_exit` (top 10 by bottleneck) | exploiter -> FBI wallet -> hop-1 wallet -> exit, time-respecting. Largest bottleneck 568.86 ETH-eq. 10/10 paths have every edge in the Parquet |
| `path_exploiter_fbi_hop2_exit_count` | 174 paths, 36 FBI wallets, 129 hop-1 wallets, 25,887.7 ETH-eq into the exits |
| `exit_inflows` | THORChain router 23,309.4 ETH-eq from 103 senders (305 transfers; 135 FBI paths); 1inch 1,727.7 (20 senders); LI.FI 1,233.5 (10); CoW 710.4 (4); Uniswap 30.4 (2) |
| `hop_distribution` | hop 0: 71 seeds; hop 1: 2,386 EOAs + 8 contracts; hop 2: 5,158 EOAs + 48 contracts (all incidents) |
| `sent_by_hop_incident` | bybit hop 1: 3,053 edges / 4,475 transfers / 1,323,881.7 ETH-eq; bybit hop 2: 6,079 / 7,919 / 547,936.1 |

THORChain router inflow: F18 reports 23,087.3. That figure is the ETH amount (297 transfers). The graph adds 8 DAI transfers (555,327 DAI = 222.1 ETH-eq at $2,500), which gives 23,309.4 ETH-eq.

## 4. Ask-it-twice, method 4 (Cypher)

Target (F10): 7,161 = 2,372 hop 1 + 4,789 hop 2.

| Block | Formulation | Total | Hop 1 | Hop 2 |
|---|---|---|---|---|
| `ask_twice_memo` | memo Section 5 item 4 verbatim, plain `[:SENT*1..2]` | **7,161** | | |
| `ask_twice_by_hop` | same match, hop = shortest depth | **7,161** | **2,372** | **4,789** |
| `ask_twice_time_respecting` | pure Cypher walk: edge 2 has `last_ts >= first_ts` of edge 1; no expansion through seeds, contracts or hubs | **7,161** | **2,372** | **4,789** |
| `ask_twice_hop_min` | stored `hop_min` property on wallets with a Bybit in-edge | 7,161 | 2,374 | 4,787 |

Reconciliation:
- The plain match and the time-respecting walk agree because the loaded edges are already the kept edges of a time-respecting, pruned expansion. 1,562 wallets have at least one 2-edge path that breaks time order (`ask_twice_time_violations`). One wallet is reached only through such paths, and it also has a direct seed edge, so the time filter removes 0 wallets.
- `hop_min` is the minimum hop over all incidents. Two wallets are hop 1 from OFAC seeds and hop 2 in the Bybit lineage: `0xc02a…6cc2` (WETH contract) and `0xa7ca…b22a` (the high-degree address in F8). That moves 2 wallets from hop 2 to hop 1. The total stays 7,161.

## 5. Browser demo (`queries/q5_demo_browser.cypher`)

Seven queries for the recording, each checked against the database (row counts in brackets): schema view [1], exploiter fan-out to FBI wallets [42 paths], shortest path to THORChain [1], 10 widest exploiter -> FBI -> hop-1 -> THORChain paths [10], top 10 conduits with their paying seeds [149 paths], neighbourhood of conduit `0x8b62…1ca1` [85 paths], and the 7,161 count. Paste the two `:param` lines first.

## Files

- `src/graph/load_neo4j.py`, `src/graph/pagerank_gds.py`, `src/graph/run_cypher_queries.py`
- `queries/q5_pagerank_paths.cypher`, `queries/q5_demo_browser.cypher`
- `queries/results/q5_*.csv` (13 files), `queries/results/q5_summary.json`
- `data/gold/graph_scores.parquet`
