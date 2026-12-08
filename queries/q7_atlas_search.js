// Q7. Atlas Search over explanations: THORChain and bridge mentions at hop 1, faceted.
// Question : Which alert explanations mention THORChain or a bridge for hop-1 wallets, and how do the
//            hits split by category and behaviour? (A second run without the hop filter shows the hop facet.)
// Store    : MongoDB Atlas Search (local ftm-atlas runs mongot; same code on Atlas M0), db aml,
//            collection explanations, index explanations_search (src/serve/atlas_indexes.py):
//            narrative = lucene.english text; category, behaviour, alert_type = token; hop = number.
//            Also searches wallet_profiles.profile_text (index profiles_search) for the same terms.
// MQL      : $search (compound: must text ["THORChain","bridge"] on narrative, filter equals hop 1)
//            for the hits; $searchMeta facet (category, behaviour string facets; hop number facet) for counts.
// Check    : run_mql_queries.py asserts (1) every hit's narrative contains "thorchain" or "bridg"
//            (case-insensitive), (2) each facet's bucket counts sum to the hit count and to count.total,
//            (3) $search hit count equals a $regex count over the same filter.
//            Until W6 writes real explanations, the hits are the docs flagged placeholder: true
//            (template text built from wallet_profiles numbers by src/serve/load_mongo.py).
// Cost     : local container, free. Runtime saved in queries/results/q7_atlas_search.json.
// Run      : mongosh "mongodb://localhost:27017/aml?directConnection=true" queries/q7_atlas_search.js
//            or python src/serve/run_mql_queries.py q7

const q7_hits = /* BEGIN PIPELINE explanations */ [
  {"$search": {
    "index": "explanations_search",
    "compound": {
      "must": [{"text": {"query": ["THORChain", "bridge"], "path": "narrative"}}],
      "filter": [{"equals": {"path": "hop", "value": 1}}]},
    "highlight": {"path": "narrative"}}},
  {"$project": {"_id": 1, "address": 1, "category": 1, "behaviour": 1, "hop": 1, "placeholder": 1,
                "narrative": 1, "score": {"$meta": "searchScore"}, "highlights": {"$meta": "searchHighlights"}}},
  {"$sort": {"score": -1, "_id": 1}}
] /* END PIPELINE */;

const q7_facets = /* BEGIN PIPELINE explanations */ [
  {"$searchMeta": {
    "index": "explanations_search",
    "facet": {
      "operator": {"compound": {
        "must": [{"text": {"query": ["THORChain", "bridge"], "path": "narrative"}}],
        "filter": [{"equals": {"path": "hop", "value": 1}}]}},
      "facets": {
        "category": {"type": "string", "path": "category"},
        "behaviour": {"type": "string", "path": "behaviour"},
        "hop": {"type": "number", "path": "hop", "boundaries": [0, 1, 2, 3, 4]}}},
    "count": {"type": "total"}}}
] /* END PIPELINE */;

const q7_facets_all_hops = /* BEGIN PIPELINE explanations */ [
  {"$searchMeta": {
    "index": "explanations_search",
    "facet": {
      "operator": {"text": {"query": ["THORChain", "bridge"], "path": "narrative"}},
      "facets": {
        "category": {"type": "string", "path": "category"},
        "behaviour": {"type": "string", "path": "behaviour"},
        "hop": {"type": "number", "path": "hop", "boundaries": [0, 1, 2, 3, 4]}}},
    "count": {"type": "total"}}}
] /* END PIPELINE */;

const q7_profiles = /* BEGIN PIPELINE wallet_profiles */ [
  {"$search": {"index": "profiles_search",
               "text": {"query": ["THORChain", "bridge"], "path": ["profile_text", "top_destinations.label"]}}},
  {"$project": {"_id": 1, "behaviour": 1, "hop": "$features.hop", "risk_score": "$features.risk_score",
                "profile_text": 1, "score": {"$meta": "searchScore"}}},
  {"$sort": {"score": -1, "_id": 1}},
  {"$limit": 20}
] /* END PIPELINE */;

if (typeof db !== "undefined") {
  const aml = db.getSiblingDB("aml");
  printjson(aml.explanations.aggregate(q7_hits).toArray());
  printjson(aml.explanations.aggregate(q7_facets).toArray());
  printjson(aml.explanations.aggregate(q7_facets_all_hops).toArray());
  printjson(aml.wallet_profiles.aggregate(q7_profiles).toArray());
}
