// Q5: PageRank conduits, laundering paths and the Cypher ask-it-twice
// Question: which non-seed wallets carry the most propagated Bybit risk; how did funds reach the
//   THORChain router; how many distinct non-seed wallets sit within 2 hops of the Bybit seeds?
// Store: Neo4j 5.26 + GDS 2.13 (local Docker ftm-neo4j; same Cypher runs on AuraDB Free).
//   Graph from src/graph/load_neo4j.py over data/parquet/subgraph_edges.parquet:
//   7,674 nodes (7,671 :Wallet, 71 :Seed, 7 :Exit from data/labels/exits.csv, 3 :Incident),
//   9,661 rels (9,590 :SENT, 71 :PART_OF).
//   w.ppr / w.risk written by src/graph/pagerank_gds.py --mode compare (GDS, virtual restart node).
// Parameters: $exploiter = seeds.parquet row with source public_reporting_onchain_verified (F5);
//   $thorchain = top row of data/eda/hop2_top_contract_dest.csv (F18, explorer label THORChain router);
//   $incident = 'bybit'.
// Check: top 20 conduits overlap the NetworkX top 20 (20/20, see docs/results/w3_graph.md);
//   every shortest-path edge exists in subgraph_edges.parquet (checked by the runner);
//   the ask-it-twice blocks return 7,161 = 2,372 hop 1 + 4,789 hop 2 (F10).
// Cost / runtime: local Docker, no cloud cost; each block runs in under 2 s (runner prints timings).
// Run: python src/graph/run_cypher_queries.py   -> queries/results/q5_<name>.csv

// name: top20_conduits
// Conduit (F19): non-seed EOA that passes funds on (out-degree > 0). Ranked by GDS personalized PageRank.
MATCH (w:Wallet)
WHERE NOT w:Seed AND NOT w.is_contract AND EXISTS { (w)-[:SENT]->() }
WITH w, COUNT { (w)-[:SENT]->() } AS out_degree
RETURN w.address AS address, w.hop_min AS hop_min, w.ppr AS ppr, w.risk AS risk,
       w.eth_eq_in AS eth_eq_in, w.eth_eq_out AS eth_eq_out, out_degree
ORDER BY ppr DESC
LIMIT 20;

// name: shortest_path_thorchain
// Shortest directed money path exploiter -> THORChain router, with the ETH-eq on each hop. 155 paths tie
// at 3 hops. The query keeps the time-respecting ones (each edge has a transfer at or after the earliest
// transfer of the edge before it) and returns the one with the largest bottleneck (smallest ETH-eq hop).
MATCH (x:Wallet {address: $exploiter}), (t:Wallet {address: $thorchain})
MATCH p = allShortestPaths((x)-[:SENT*..6]->(t))
WHERE all(i IN range(1, length(p) - 1) WHERE relationships(p)[i].last_ts >= relationships(p)[i - 1].first_ts)
WITH p, reduce(m = 1e18, r IN relationships(p) | CASE WHEN r.eth_eq < m THEN r.eth_eq ELSE m END) AS bottleneck
ORDER BY bottleneck DESC, [n IN nodes(p) | n.address] LIMIT 1
RETURN length(p) AS hops, round(bottleneck, 2) AS bottleneck_eth_eq,
       [n IN nodes(p) | n.address] AS path_addresses,
       [n IN nodes(p) | CASE WHEN n:Exit THEN 'Exit' WHEN n:Seed THEN 'Seed' ELSE 'Wallet' END] AS path_labels,
       [r IN relationships(p) | round(r.eth_eq, 2)] AS eth_eq_per_hop,
       [r IN relationships(p) | toString(r.first_ts)] AS first_ts_per_hop,
       [r IN relationships(p) | toString(r.last_ts)] AS last_ts_per_hop;

// name: all_shortest_paths_thorchain_count
// How many distinct shortest paths, and through how many FBI wallets and hop-1 wallets.
MATCH (x:Wallet {address: $exploiter}), (t:Wallet {address: $thorchain})
MATCH p = allShortestPaths((x)-[:SENT*..6]->(t))
WITH p, all(i IN range(1, length(p) - 1)
            WHERE relationships(p)[i].last_ts >= relationships(p)[i - 1].first_ts) AS time_ok
RETURN length(p) AS hops, count(p) AS n_paths, count(CASE WHEN time_ok THEN 1 END) AS n_time_respecting,
       count(DISTINCT nodes(p)[1]) AS distinct_hop1_nodes,
       count(DISTINCT nodes(p)[2]) AS distinct_hop2_nodes;

// name: path_exploiter_fbi_hop2_exit
// Exploiter -> FBI-listed wallet -> hop-1 wallet of the FBI wallet -> exit (THORChain router, or any :Exit).
// Time-respecting: each later edge has a transfer at or after the earliest transfer of the edge before it.
// Bottleneck = smallest ETH-eq along the path; top 10 paths by bottleneck.
MATCH (x:Wallet {address: $exploiter})-[r1:SENT {incident: $incident}]->(f:Seed)
      -[r2:SENT {incident: $incident}]->(h:Wallet)-[r3:SENT {incident: $incident}]->(e:Wallet)
WHERE (f)-[:PART_OF {source: 'fbi_ic3_psa250226'}]->(:Incident {id: $incident})
  AND NOT h:Seed AND (e:Exit OR e.address = $thorchain)
  AND r2.last_ts >= r1.first_ts AND r3.last_ts >= r2.first_ts
WITH x, f, h, e, r1, r2, r3,
     reduce(m = r1.eth_eq, v IN [r2.eth_eq, r3.eth_eq] | CASE WHEN v < m THEN v ELSE m END) AS bottleneck
RETURN x.address AS exploiter, f.address AS fbi_wallet, h.address AS hop1_wallet, e.address AS exit,
       round(r1.eth_eq, 2) AS eth_eq_1, round(r2.eth_eq, 2) AS eth_eq_2, round(r3.eth_eq, 2) AS eth_eq_3,
       round(bottleneck, 2) AS bottleneck_eth_eq, toString(r1.first_ts) AS ts_1,
       toString(r2.first_ts) AS ts_2, toString(r3.first_ts) AS ts_3, h.ppr AS hop1_ppr
ORDER BY bottleneck DESC
LIMIT 10;

// name: path_exploiter_fbi_hop2_exit_count
// Totals for the same pattern: paths, FBI wallets and hop-1 wallets that reach the exit, ETH-eq into the exit.
MATCH (x:Wallet {address: $exploiter})-[r1:SENT {incident: $incident}]->(f:Seed)
      -[r2:SENT {incident: $incident}]->(h:Wallet)-[r3:SENT {incident: $incident}]->(e:Wallet)
WHERE (f)-[:PART_OF {source: 'fbi_ic3_psa250226'}]->(:Incident {id: $incident})
  AND NOT h:Seed AND (e:Exit OR e.address = $thorchain)
  AND r2.last_ts >= r1.first_ts AND r3.last_ts >= r2.first_ts
WITH count(*) AS n_paths, count(DISTINCT f) AS fbi_wallets, collect(DISTINCT h) AS hs, collect(DISTINCT r3) AS r3s
RETURN n_paths, fbi_wallets, size(hs) AS hop1_wallets,
       round(reduce(s = 0.0, r IN r3s | s + r.eth_eq), 1) AS eth_eq_into_exit;

// name: exit_inflows
// Every labelled exit in the graph: Bybit-lineage ETH-eq it received, senders, and how many of those
// senders sit on a time-respecting exploiter -> FBI wallet -> hop-1 wallet -> exit path.
MATCH (e:Exit)<-[r:SENT {incident: $incident}]-(h:Wallet)
WITH e, collect(DISTINCT h) AS senders, sum(r.eth_eq) AS eth_eq_in, sum(r.n) AS transfers
OPTIONAL MATCH (x:Wallet {address: $exploiter})-[r1:SENT {incident: $incident}]->(f:Seed)
               -[r2:SENT {incident: $incident}]->(h2:Wallet)-[r3:SENT {incident: $incident}]->(e)
WHERE NOT h2:Seed AND r2.last_ts >= r1.first_ts AND r3.last_ts >= r2.first_ts
  AND (f)-[:PART_OF {source: 'fbi_ic3_psa250226'}]->(:Incident {id: $incident})
RETURN e.address AS exit, e.exit_name AS name, e.exit_category AS category, e.hop_min AS hop_min,
       size(senders) AS bybit_senders, transfers, round(eth_eq_in, 1) AS bybit_eth_eq_in,
       count(DISTINCT h2) AS senders_on_fbi_paths, count(r3) AS fbi_paths
ORDER BY bybit_eth_eq_in DESC;

// name: hop_distribution
// Wallets by hop_min and role, with the SENT edges that arrive at each hop.
MATCH (w:Wallet)
WITH w.hop_min AS hop_min, w:Seed AS is_seed, w.is_contract AS is_contract, count(*) AS wallets
RETURN hop_min, is_seed, is_contract, wallets
ORDER BY hop_min, is_seed, is_contract;

// name: sent_by_hop_incident
MATCH ()-[r:SENT]->()
RETURN r.incident AS incident, r.hop AS hop, count(*) AS sent_edges, sum(r.n) AS transfers,
       round(sum(r.eth_eq), 1) AS eth_eq
ORDER BY incident, hop;

// name: ask_twice_memo
// Memo Section 5 item 4, verbatim: plain variable-length match over Bybit SENT edges.
MATCH (s:Seed)-[:PART_OF]->(:Incident {id:'bybit'})
MATCH (s)-[r:SENT*1..2]->(w:Wallet)
WHERE NOT w:Seed AND all(x IN r WHERE x.incident='bybit')
RETURN count(DISTINCT w) AS wallets_within_2_hops;

// name: ask_twice_by_hop
// Same plain traversal, split by the shortest depth at which each wallet is reached.
MATCH (s:Seed)-[:PART_OF]->(:Incident {id:'bybit'})
MATCH (s)-[r:SENT*1..2]->(w:Wallet)
WHERE NOT w:Seed AND all(x IN r WHERE x.incident='bybit')
WITH w, min(size(r)) AS depth
RETURN count(w) AS wallets_within_2_hops,
       count(CASE WHEN depth = 1 THEN 1 END) AS at_hop1,
       count(CASE WHEN depth = 2 THEN 1 END) AS at_hop2;

// name: ask_twice_time_respecting
// Pure-Cypher time-respecting walk with the F10 pruning rules (method 2 logic):
//   depth 1: any Bybit seed -> w; depth 2: seed -[r1]-> a -[r2]-> w with a transfer on r2 at or after the
//   earliest transfer on r1, and a not a seed, contract or hub (no expansion through them).
//   For aggregated edges, "some r2 transfer after some r1 transfer" is exactly r2.last_ts >= r1.first_ts.
MATCH (s:Seed)-[:PART_OF]->(i:Incident {id:'bybit'})
MATCH (s)-[r1:SENT {incident:'bybit'}]->(a:Wallet)
OPTIONAL MATCH (a)-[r2:SENT {incident:'bybit'}]->(b:Wallet)
  WHERE NOT a:Seed AND NOT a.is_contract AND NOT a.is_hub AND r2.last_ts >= r1.first_ts
WITH collect(DISTINCT a) AS d1, collect(DISTINCT b) AS d2
WITH [w IN d1 WHERE NOT w:Seed] AS h1, [w IN d2 WHERE NOT w:Seed] AS h2all
WITH h1, [w IN h2all WHERE NOT w IN h1] AS h2
RETURN size(h1) + size(h2) AS wallets_within_2_hops, size(h1) AS at_hop1, size(h2) AS at_hop2;

// name: ask_twice_time_violations
// Reconciliation: 2-edge Bybit paths whose second edge ends before the first starts (a plain match would
// accept them), and how many wallets are reachable only through such paths.
MATCH (s:Seed)-[:PART_OF]->(:Incident {id:'bybit'})
MATCH (s)-[r1:SENT {incident:'bybit'}]->(a:Wallet)-[r2:SENT {incident:'bybit'}]->(w:Wallet)
WHERE NOT w:Seed
WITH w, collect(r2.last_ts >= r1.first_ts) AS ok
WITH count(CASE WHEN NOT all(x IN ok WHERE x) THEN 1 END) AS wallets_with_a_violating_path,
     count(CASE WHEN none(x IN ok WHERE x) THEN 1 END) AS wallets_only_on_violating_paths,
     collect(CASE WHEN none(x IN ok WHERE x) THEN w END) AS only_bad
RETURN wallets_with_a_violating_path, wallets_only_on_violating_paths,
       size([w IN only_bad WHERE NOT EXISTS { (:Seed)-[:SENT {incident:'bybit'}]->(w) }]) AS lost_if_time_respecting;

// name: ask_twice_hop_min
// Reconciliation with the stored hop: each SENT edge keeps the extraction's hop column.
// w.hop_min is the minimum across every loaded incident, so this check reads the bybit edges only.
MATCH (w:Wallet)<-[r:SENT {incident:'bybit'}]-()
WHERE NOT w:Seed
WITH w, min(r.hop) AS hop
WHERE hop IN [1, 2]
RETURN count(w) AS wallets_within_2_hops,
       count(CASE WHEN hop = 1 THEN 1 END) AS at_hop1,
       count(CASE WHEN hop = 2 THEN 1 END) AS at_hop2;
