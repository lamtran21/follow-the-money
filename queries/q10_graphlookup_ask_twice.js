// Q10. Ask-it-twice, method 5: $graphLookup from the Bybit seeds over aml.edges_bybit.
// Question : How many distinct non-seed wallets lie within 2 hops of the 52 Bybit seeds
//            (exploiter + 51 FBI wallets), Feb 21 - Mar 10 2025? Expected 7,161 = 2,372 hop 1 + 4,789 hop 2 (F10).
// Store    : MongoDB (local ftm-atlas; same code on Atlas M0), db aml. Start docs: wallet_profiles with
//            is_bybit_seed = true. Graph: edges_bybit (12,394 docs, one per kept Bybit-lineage transfer).
// MQL      : $graphLookup startWith _id, connectFromField "to", connectToField "from", maxDepth 1
//            (depth 0 = hop 1, depth 1 = hop 2), then min hop per wallet, drop seeds, count.
// Time order: $graphLookup is not time-respecting. It follows any edge out of a reached wallet, including
//            edges dated before the wallet was funded, and it walks through hubs and contracts.
//            edges_bybit holds only the edges the hop expansion kept (data/parquet/subgraph_edges.parquet,
//            bybit_lineage = true): every hop-2 edge there already leaves its sender after the sender's
//            first tainted inflow, and no edge leaves a hub, a contract or a seed at hop 2. Restricting the
//            traversal to these kept edges therefore gives the time-respecting, pruned answer.
//            Checked in DuckDB: 0 of the 7,919 hop-2 edges predate their sender's first inflow from a seed,
//            and 0 leave a contract, a hub or a seed.
//            The runner also runs the same pipeline over all 17,447 raw Bybit-lineage edges
//            (data/parquet/edges_raw.parquet, loaded into a temporary collection and dropped after):
//            that count (7,703) is the non-time-respecting, unpruned reach, 542 wallets more.
// Check    : equals 7,161 / 2,372 / 4,789 from BigQuery (F10), DuckDB recursive walk
//            (src/eda/ask_twice_duckdb.py) and Cypher (W3, queries/q5*).
// Cost     : local container, free. Runtime saved in queries/results/q10_graphlookup_ask_twice.json.
// Run      : mongosh "mongodb://localhost:27017/aml?directConnection=true" queries/q10_graphlookup_ask_twice.js
//            or python src/serve/run_mql_queries.py q10

const q10_reach = /* BEGIN PIPELINE wallet_profiles */ [
  {"$match": {"is_bybit_seed": true}},
  {"$graphLookup": {"from": "edges_bybit", "startWith": "$_id", "connectFromField": "to",
                    "connectToField": "from", "as": "reach", "maxDepth": 1, "depthField": "depth"}},
  {"$unwind": "$reach"},
  {"$group": {"_id": "$reach.to", "hop": {"$min": {"$add": ["$reach.depth", 1]}}}},
  {"$lookup": {"from": "wallet_profiles", "localField": "_id", "foreignField": "_id",
               "pipeline": [{"$match": {"is_bybit_seed": true}}, {"$project": {"_id": 1}}], "as": "seed"}},
  {"$match": {"seed": {"$size": 0}}},
  {"$group": {"_id": null, "wallets": {"$sum": 1},
              "hop1": {"$sum": {"$cond": [{"$eq": ["$hop", 1]}, 1, 0]}},
              "hop2": {"$sum": {"$cond": [{"$eq": ["$hop", 2]}, 1, 0]}}}},
  {"$project": {"_id": 0, "wallets": 1, "hop1": 1, "hop2": 1}}
] /* END PIPELINE */;

if (typeof db !== "undefined") {
  const aml = db.getSiblingDB("aml");
  printjson(aml.wallet_profiles.aggregate(q10_reach, {allowDiskUse: true}).toArray());
}
