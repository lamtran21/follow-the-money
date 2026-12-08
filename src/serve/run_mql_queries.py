"""Run the MQL queries Q6, Q7, Q10 with pymongo (mongosh not required) and save results + checks.

The pipelines are read verbatim from queries/q6_alert_windows.js, q7_atlas_search.js and
q10_graphlookup_ask_twice.js (strict-JSON arrays between /* BEGIN PIPELINE <collection> */ and
/* END PIPELINE */), so the .js files and this runner execute the same MQL.

    python src/serve/run_mql_queries.py            # all
    python src/serve/run_mql_queries.py q6 q10     # some
Results: queries/results/q6_alert_windows.{json,csv}, q7_atlas_search.json, q10_graphlookup_ask_twice.json
"""
from __future__ import annotations

import datetime as dt
import json
import re
import sys
import time
from pathlib import Path

import duckdb
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.serve.mongo_conn import ROOT, get_db  # noqa: E402

Q = ROOT / "queries"
RES = Q / "results"
PIPE_RE = re.compile(r"const (\w+) = /\* BEGIN PIPELINE (\w+) \*/ (.*?) /\* END PIPELINE \*/", re.S)
W4_ALERTS = ROOT / "data" / "stream" / "v2" / "gold" / "alerts"
W5_ALERTS = ROOT / "data" / "serve" / "alerts_batch_replay.parquet"


def pipelines(js: str) -> dict[str, tuple[str, list]]:
    text = (Q / js).read_text(encoding="utf-8")
    return {name: (coll, json.loads(body)) for name, coll, body in PIPE_RE.findall(text)}


def run(db, coll: str, pipe: list, **kw) -> tuple[list, float]:
    t0 = time.perf_counter()
    out = list(db[coll].aggregate(pipe, allowDiskUse=True, **kw))
    return out, round((time.perf_counter() - t0) * 1000, 1)


def with_match(pipe: list, match: dict) -> list:
    p = json.loads(json.dumps(pipe))
    if p and "$match" in p[0] and p[0]["$match"] == {}:
        p[0] = {"$match": match}
    return p


def dump(name: str, obj) -> None:
    RES.mkdir(parents=True, exist_ok=True)
    (RES / name).write_text(json.dumps(obj, indent=2, default=str), encoding="utf-8")


# ---------------------------------------------------------------- Q6
def q6_set(db, P, match, parquet, label) -> dict:
    # A running stream writes Mongo first and Parquet second in each micro-batch. Compare only alerts
    # first written before a cutoff a minute ago, on both sides, so an in-flight batch does not count.
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    cols = [c[0] for c in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{parquet}', hive_partitioning = true, "
                                      f"union_by_name = true)").fetchall()]
    cutoff = dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=60)
    if "written_at" in cols:
        match = {**match, "written_at": {"$lt": cutoff}}
        pq_where = f"WHERE CAST(written_at AS TIMESTAMP) < TIMESTAMP '{cutoff.replace(tzinfo=None):%Y-%m-%d %H:%M:%S.%f}'"
    else:
        pq_where = ""
    win, t_win = run(db, "alerts", with_match(P["q6_windows"][1], match))
    top, t_top = run(db, "alerts", with_match(P["q6_top_wallets"][1], match))
    cov, t_cov = run(db, "alerts", with_match(P["q6_profile_coverage"][1], match))
    dd = con.execute(f"""
      WITH a AS (SELECT DISTINCT tx_hash, address, alert_type, event_time
                 FROM read_parquet('{parquet}', hive_partitioning = true, union_by_name = true) {pq_where})
      SELECT alert_type, time_bucket(INTERVAL 5 MINUTE, CAST(event_time AS TIMESTAMPTZ)) AS window_start,
             COUNT(*) AS alerts
      FROM a GROUP BY 1, 2 ORDER BY 2, 1""").df()
    mq = pd.DataFrame([{"alert_type": r["alert_type"], "window_start": pd.Timestamp(r["window_start"]).tz_convert("UTC"),
                        "alerts": r["alerts"]} for r in win], columns=["alert_type", "window_start", "alerts"])
    dd["window_start"] = pd.to_datetime(dd.window_start, utc=True)
    m = mq.merge(dd, on=["alert_type", "window_start"], how="outer", suffixes=("_mql", "_duckdb"), indicator=True)
    diff = m[(m._merge != "both") | (m.alerts_mql != m.alerts_duckdb)]
    checks = {"alert_set": label, "mongo_filter": match, "parquet": parquet, "written_before": cutoff.isoformat(),
              "windows_mql": len(mq), "windows_duckdb": len(dd),
              "alerts_mql": int(mq.alerts.sum()) if len(mq) else 0, "alerts_duckdb": int(dd.alerts.sum()),
              "rows_differing": len(diff), "pass": len(diff) == 0 and len(mq) > 0}
    print(f"Q6 [{label}] windows MQL {len(mq)} vs DuckDB {len(dd)}; alerts {checks['alerts_mql']} vs "
          f"{checks['alerts_duckdb']}; differing rows {len(diff)} -> {'PASS' if checks['pass'] else 'FAIL'} "
          f"({t_win} ms)")
    return {"runtime_ms": {"windows": t_win, "top_wallets": t_top, "profile_coverage": t_cov},
            "checks": checks, "by_type": {k: int(v) for k, v in mq.groupby("alert_type").alerts.sum().items()},
            "busiest_windows": sorted(win, key=lambda r: -r["alerts"])[:10], "top_wallets": top,
            "profile_coverage": cov, "windows": win}


def q6(db) -> dict:
    P = pipelines("q6_alert_windows.js")
    sets = []
    if W4_ALERTS.exists() and any(W4_ALERTS.rglob("*.parquet")) and             db.alerts.count_documents({"loaded_by": {"$exists": False}}) > 0:
        sets.append(({"loaded_by": {"$exists": False}}, (W4_ALERTS / "**" / "*.parquet").as_posix(),
                     "W4 stream alerts (data/stream/v2/gold/alerts)"))
    if W5_ALERTS.exists() and db.alerts.count_documents({"loaded_by": "w5_batch_replay"}) > 0:
        sets.append(({"loaded_by": "w5_batch_replay"}, W5_ALERTS.as_posix(),
                     "W5 batch replay Feb 21-22 (data/serve/alerts_batch_replay.parquet)"))
    results = [q6_set(db, P, *s) for s in sets]
    out = {"query": "Q6 alert windows", "ran_at": dt.datetime.now(dt.timezone.utc).isoformat(),
           "checks": {"pass": bool(results) and all(r["checks"]["pass"] for r in results),
                      "sets": [r["checks"] for r in results]},
           "sets": [{k: v for k, v in r.items() if k != "windows"} for r in results]}
    dump("q6_alert_windows.json", out)
    rows = [dict(w, alert_set=r["checks"]["alert_set"]) for r in results for w in r["windows"]]
    pd.DataFrame(rows).to_csv(RES / "q6_alert_windows.csv", index=False)
    return out


# ---------------------------------------------------------------- Q7
def q7(db) -> dict:
    P = pipelines("q7_atlas_search.js")
    hits, t_hits = run(db, "explanations", P["q7_hits"][1])
    meta, t_meta = run(db, "explanations", P["q7_facets"][1])
    meta_all, t_all = run(db, "explanations", P["q7_facets_all_hops"][1])
    prof, t_prof = run(db, "wallet_profiles", P["q7_profiles"][1])
    rx = re.compile(r"thorchain|bridg", re.I)
    n_regex = db.explanations.count_documents({"hop": 1, "narrative": {"$regex": "thorchain|bridge", "$options": "i"}})

    def facet_ok(m):
        if not m:
            return False, {}
        m = m[0]
        total = m["count"]["total"]
        sums = {k: sum(b["count"] for b in v["buckets"]) for k, v in m["facet"].items()}
        return all(s == total for s in sums.values()), {"total": total, "bucket_sums": sums}

    ok_f, f_info = facet_ok(meta)
    ok_all, all_info = facet_ok(meta_all)
    checks = {"hits": len(hits), "every_hit_contains_term": all(rx.search(h["narrative"]) for h in hits),
              "facets_sum_to_total": ok_f, "facet_info": f_info, "facets_total_equals_hits": f_info.get("total") == len(hits),
              "regex_count_same_filter": n_regex, "search_equals_regex": n_regex == len(hits),
              "all_hops_facets_sum": ok_all, "all_hops_info": all_info,
              "placeholder_hits": sum(bool(h.get("placeholder")) for h in hits)}
    checks["pass"] = bool(hits) and checks["every_hit_contains_term"] and ok_f and checks["facets_total_equals_hits"] \
        and checks["search_equals_regex"] and ok_all
    out = {"query": "Q7 Atlas Search THORChain / bridge", "ran_at": dt.datetime.now(dt.timezone.utc).isoformat(),
           "runtime_ms": {"hits": t_hits, "facets": t_meta, "facets_all_hops": t_all, "profiles": t_prof},
           "checks": checks, "facets_hop1": meta, "facets_all_hops": meta_all,
           "hits": [{k: h.get(k) for k in ("_id", "address", "category", "behaviour", "hop", "placeholder", "score",
                                         "narrative")} for h in hits],
           "profile_hits": prof}
    dump("q7_atlas_search.json", out)
    print(f"Q7 hits {len(hits)} (placeholders {checks['placeholder_hits']}), facets total {f_info.get('total')}, "
          f"regex {n_regex}, profile hits {len(prof)} -> {'PASS' if checks['pass'] else 'FAIL'} ({t_hits} ms)")
    return out


# ---------------------------------------------------------------- Q10
def q10(db) -> dict:
    P = pipelines("q10_graphlookup_ask_twice.js")
    pipe = P["q10_reach"][1]
    res, t = run(db, "wallet_profiles", pipe)
    r = res[0] if res else {}
    expected = {"wallets": 7161, "hop1": 2372, "hop2": 4789}
    # contrast: same pipeline over every raw Bybit-lineage edge (no time order, no pruning)
    raw = pd.read_parquet(ROOT / "data" / "parquet" / "edges_raw.parquet")
    raw = raw[raw.bybit_lineage]
    tmp = db["tmp_edges_raw_bybit"]
    tmp.drop()
    tmp.insert_many([{"from": a, "to": b} for a, b in zip(raw.from_address, raw.to_address)])
    tmp.create_index("from")
    pipe_raw = json.loads(json.dumps(pipe).replace('"from": "edges_bybit"', '"from": "tmp_edges_raw_bybit"'))
    res_raw, t_raw = run(db, "wallet_profiles", pipe_raw)
    tmp.drop()
    rr = res_raw[0] if res_raw else {}
    checks = {"result": r, "expected": expected, "pass": r == expected,
              "raw_edges_contrast": {"edges": len(raw), "result": rr,
                                     "extra_wallets_vs_kept": (rr.get("wallets", 0) - r.get("wallets", 0))},
              "edges_bybit_docs": db.edges_bybit.estimated_document_count(),
              "seeds": db.wallet_profiles.count_documents({"is_bybit_seed": True})}
    out = {"query": "Q10 $graphLookup ask-it-twice", "ran_at": dt.datetime.now(dt.timezone.utc).isoformat(),
           "runtime_ms": {"kept_edges": t, "raw_edges": t_raw}, "checks": checks}
    dump("q10_graphlookup_ask_twice.json", out)
    print(f"Q10 $graphLookup: {r} expected {expected} -> {'PASS' if checks['pass'] else 'FAIL'} ({t} ms); "
          f"raw edges: {rr} ({t_raw} ms)")
    return out


def main() -> None:
    which = [a.lower() for a in sys.argv[1:]] or ["q6", "q7", "q10"]
    db = get_db("writer")
    fns = {"q6": q6, "q7": q7, "q10": q10}
    ok = True
    for w in which:
        ok &= bool(fns[w](db)["checks"]["pass"])
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
