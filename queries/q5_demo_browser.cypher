// Q5 demo: Neo4j Browser queries for the recording (http://localhost:7474, or the AuraDB console)
// Question: show the Bybit money trail as a picture: exploiter -> FBI wallets -> hop-1 wallets -> THORChain.
// Store: Neo4j (ftm-neo4j local Docker or AuraDB Free), graph loaded by src/graph/load_neo4j.py,
//   ppr / risk from src/graph/pagerank_gds.py.
// Check: the numbers each query shows match queries/results/q5_*.csv (same graph, same parameters).
// Runtime: each query renders in under 2 s on the 7,674-node graph, no cloud cost locally.
// Addresses: exploiter from data/parquet/seeds.parquet (source public_reporting_onchain_verified, F5),
//   THORChain router from data/eda/hop2_top_contract_dest.csv row 1 (F18, public explorer label).
// Paste the two :param lines first, then run one query at a time.
// Style tip: in the Browser, set Wallet caption = address, size by ppr, Seed nodes show as a second colour.

:param exploiter => '0x47666fab8bd0ac7003bce3f5c3585383f09486e2';
:param thorchain => '0xd37bbe5744d730a1d98d8dc97c42f0ca46ad7146';

// 1. The model: every label and relationship type
CALL db.schema.visualization();

// 2. Day 0: exploiter fans out to the FBI-listed wallets (one edge per wallet, eth_eq on each edge)
MATCH p = (x:Wallet {address: $exploiter})-[r:SENT {incident: 'bybit'}]->(f:Seed)
RETURN p;

// 3. Shortest money path exploiter -> THORChain router (3 hops)
MATCH (x:Wallet {address: $exploiter}), (t:Wallet {address: $thorchain})
MATCH p = shortestPath((x)-[:SENT*..6]->(t))
RETURN p;

// 4. The 10 strongest time-respecting paths exploiter -> FBI wallet -> hop-1 wallet -> THORChain
MATCH p = (x:Wallet {address: $exploiter})-[r1:SENT {incident: 'bybit'}]->(f:Seed)
          -[r2:SENT {incident: 'bybit'}]->(h:Wallet)-[r3:SENT {incident: 'bybit'}]->(t:Wallet {address: $thorchain})
WHERE NOT h:Seed AND r2.last_ts >= r1.first_ts AND r3.last_ts >= r2.first_ts
WITH p, reduce(m = r1.eth_eq, v IN [r2.eth_eq, r3.eth_eq] | CASE WHEN v < m THEN v ELSE m END) AS bottleneck
ORDER BY bottleneck DESC LIMIT 10
RETURN p;

// 5. Top 10 PageRank conduits and the seeds that paid them
MATCH (w:Wallet) WHERE NOT w:Seed AND NOT w.is_contract AND EXISTS { (w)-[:SENT]->() }
WITH w ORDER BY w.ppr DESC LIMIT 10
MATCH p = (s:Seed)-[:SENT]->(w)
RETURN p;

// 6. One conduit's neighbourhood: in from seeds, out to hop-2 wallets (0x8b62...1ca1, top conduit, F20)
MATCH p = (s)-[:SENT]->(w:Wallet {address: '0x8b62111bd342c352daf453ccd0676833c0a31ca1'})-[:SENT]->(o)
RETURN p;

// 7. The ask-it-twice number on screen: 7,161 wallets within 2 hops of the Bybit seeds
MATCH (s:Seed)-[:PART_OF]->(:Incident {id:'bybit'})
MATCH (s)-[r:SENT*1..2]->(w:Wallet)
WHERE NOT w:Seed AND all(x IN r WHERE x.incident='bybit')
RETURN count(DISTINCT w) AS wallets_within_2_hops;
