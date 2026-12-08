// Q6. Alerts per 5-minute window by alert type, with rolling counts and wallet context.
// Question : How many alerts of each type (LIST_HIT, GRAPH_HIT, PASS_THROUGH) fire per 5-minute
//            event-time window, what is the rolling 1-hour count, and which alerted wallets matter most?
// Store    : MongoDB (local ftm-atlas, mongodb-atlas-local; same code on Atlas M0), db aml,
//            collection alerts, $lookup into wallet_profiles.
// MQL      : $dateTrunc (5-minute bins) -> $group -> $setWindowFields (rolling 1 h = current bin plus the
//            11 before it, cumulative per type) ; second pipeline $group per wallet -> $lookup wallet_profiles.
// Check    : src/serve/run_mql_queries.py recomputes the same (alert_type, window_start, count) rows in
//            DuckDB over the Parquet copy of the same alerts (W4 stream archive data/stream/v2/gold/alerts
//            when it exists, else data/serve/alerts_batch_replay.parquet from src/serve/backfill_alerts.py).
//            Pass = identical row sets and equal totals. Also reports the share of alerts with a profile.
// Cost     : local container, free. Runtime is printed by the runner and saved with the result
//            (queries/results/q6_alert_windows.json, q6_alert_windows.csv).
// Run      : mongosh "mongodb://localhost:27017/aml?directConnection=true" queries/q6_alert_windows.js
//            or python src/serve/run_mql_queries.py q6
// The runner reads the pipelines between the BEGIN/END markers verbatim (strict JSON) and may replace
// the first {"$match": {}} with a filter on the alert set under test (e.g. loaded_by).

const q6_windows = /* BEGIN PIPELINE alerts */ [
  {"$match": {}},
  {"$group": {
    "_id": {"alert_type": "$alert_type",
            "window_start": {"$dateTrunc": {"date": "$event_time", "unit": "minute", "binSize": 5}}},
    "alerts": {"$sum": 1},
    "wallets": {"$addToSet": "$address"},
    "p50_latency_s": {"$median": {"input": "$latency_s", "method": "approximate"}}}},
  {"$project": {"_id": 0, "alert_type": "$_id.alert_type", "window_start": "$_id.window_start",
                "alerts": 1, "distinct_wallets": {"$size": "$wallets"}, "p50_latency_s": 1}},
  {"$setWindowFields": {
    "partitionBy": "$alert_type",
    "sortBy": {"window_start": 1},
    "output": {
      "rolling_1h": {"$sum": "$alerts", "window": {"range": [-55, 0], "unit": "minute"}},
      "cumulative": {"$sum": "$alerts", "window": {"documents": ["unbounded", "current"]}}}}},
  {"$sort": {"window_start": 1, "alert_type": 1}}
] /* END PIPELINE */;

const q6_top_wallets = /* BEGIN PIPELINE alerts */ [
  {"$match": {}},
  {"$group": {"_id": "$address", "alerts": {"$sum": 1}, "types": {"$addToSet": "$alert_type"},
              "first_alert": {"$min": "$event_time"}, "last_alert": {"$max": "$event_time"}}},
  {"$sort": {"alerts": -1, "_id": 1}},
  {"$limit": 15},
  {"$lookup": {"from": "wallet_profiles", "localField": "_id", "foreignField": "_id", "as": "p"}},
  {"$unwind": {"path": "$p", "preserveNullAndEmptyArrays": true}},
  {"$project": {"_id": 0, "address": "$_id", "alerts": 1, "types": 1, "first_alert": 1, "last_alert": 1,
                "risk_score": "$p.features.risk_score", "hop": "$p.features.hop", "behaviour": "$p.behaviour",
                "eth_eq_in": "$p.features.eth_eq_in", "eth_eq_out": "$p.features.eth_eq_out"}}
] /* END PIPELINE */;

const q6_profile_coverage = /* BEGIN PIPELINE alerts */ [
  {"$match": {}},
  {"$lookup": {"from": "wallet_profiles", "localField": "address", "foreignField": "_id",
               "pipeline": [{"$project": {"_id": 1}}], "as": "p"}},
  {"$group": {"_id": "$alert_type", "alerts": {"$sum": 1},
              "with_profile": {"$sum": {"$cond": [{"$gt": [{"$size": "$p"}, 0]}, 1, 0]}}}},
  {"$sort": {"_id": 1}}
] /* END PIPELINE */;

if (typeof db !== "undefined") {
  const aml = db.getSiblingDB("aml");
  printjson(aml.alerts.aggregate(q6_windows).toArray().slice(0, 20));
  printjson(aml.alerts.aggregate(q6_top_wallets).toArray());
  printjson(aml.alerts.aggregate(q6_profile_coverage).toArray());
}
