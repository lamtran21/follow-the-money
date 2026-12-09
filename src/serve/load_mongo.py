"""Load the serve layer into MongoDB (local ftm-atlas or Atlas M0): database `aml`.

Collections (contract: docs/advisor_memo.md Section 4):
  wallet_profiles  _id = address. features, incidents array, top_paths (embedded), behaviour, profile_text
  edges_bybit      _id = edge_id. One kept, time-respecting Bybit hop edge (from, to, hop, ts, eth_eq)
  alerts           written by W4 (streaming). This script creates the collection, validator and indexes only
  explanations     written by W6 (AI). This script creates the collection and validator, and seeds a few
                   docs flagged placeholder=true (built from stored facts) so Q7 can be tested

Inputs are arguments. Defaults use what exists today (data/parquet/*). When W1 writes data/gold/* and
W3 writes data/gold/graph_scores.parquet, the loader picks them up (gold wins over parquet).

Run:  python src/serve/load_mongo.py            (idempotent: drops and reloads wallet_profiles, edges_bybit)
      python src/serve/load_mongo.py --keep-alerts-indexes-only   (only create alerts/explanations setup)
"""
from __future__ import annotations

import argparse
import datetime as dt
import math
import sys
from pathlib import Path

import duckdb
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.serve.mongo_conn import ROOT, get_db  # noqa: E402

PQ = ROOT / "data" / "parquet"
GOLD = ROOT / "data" / "gold"
ETH_USD = 2500.0  # same fixed assumption as src/graph/score_graph.py (F20 caveat)
ETHLIKE = ("ETH", "WETH", "stETH", "wstETH", "mETH", "cmETH")
TTL_DAYS = 14
M0_CAP_MB = 300
# Public explorer label from F18 (not yet verified in-pipeline). Used only to annotate destinations.
KNOWN_DEST = {"0xd37bbe5744d730a1d98d8dc97c42f0ca46ad7146": "THORChain router (public explorer label, F18)"}


def first_existing(*paths: Path) -> Path | None:
    for p in paths:
        if p and Path(p).exists():
            return Path(p)
    return None


# ---------------------------------------------------------------- validators
V_WALLET = {"$jsonSchema": {
    "bsonType": "object",
    "required": ["_id", "features", "incidents", "top_paths", "updated_at"],
    "properties": {
        "_id": {"bsonType": "string", "pattern": "^0x[0-9a-f]{40}$"},
        "is_seed": {"bsonType": "bool"},
        "is_bybit_seed": {"bsonType": "bool"},
        "behaviour": {"enum": ["listed_seed", "pass_through", "fan_out", "contract", "sink", "other"]},
        "features": {"bsonType": "object", "required": ["risk_score", "hop"],
                     "properties": {"risk_score": {"bsonType": ["double", "int"], "minimum": 0, "maximum": 1},
                                    "hop": {"bsonType": "int", "minimum": 0, "maximum": 3}}},
        "incidents": {"bsonType": "array", "items": {"bsonType": "object", "required": ["incident_id", "hop"]}},
        "top_paths": {"bsonType": "array", "maxItems": 3},
        "profile_text": {"bsonType": "string"},
        "updated_at": {"bsonType": "date"},
    }}}
V_EDGE = {"$jsonSchema": {
    "bsonType": "object",
    "required": ["_id", "tx_hash", "from", "to", "hop", "ts", "eth_eq"],
    "properties": {
        "_id": {"bsonType": "string"},
        "tx_hash": {"bsonType": "string", "pattern": "^0x[0-9a-f]{64}$"},
        "from": {"bsonType": "string", "pattern": "^0x[0-9a-f]{40}$"},
        "to": {"bsonType": "string", "pattern": "^0x[0-9a-f]{40}$"},
        "hop": {"bsonType": "int", "minimum": 1, "maximum": 3},
        "ts": {"bsonType": "date"},
        "eth_eq": {"bsonType": ["double", "int"], "minimum": 0},
    }}}
V_ALERT = {"$jsonSchema": {
    "bsonType": "object",
    "required": ["tx_hash", "address", "alert_type", "event_time"],
    "properties": {
        "tx_hash": {"bsonType": "string"},
        "address": {"bsonType": "string"},
        "alert_type": {"enum": ["LIST_HIT", "GRAPH_HIT", "PASS_THROUGH"]},
        "source": {"bsonType": "string"},
        "event_time": {"bsonType": "date"},
        "written_at": {"bsonType": "date"},
        "latency_s": {"bsonType": ["double", "int", "null"]},
    }}}
V_EXPL = {"$jsonSchema": {
    "bsonType": "object",
    "required": ["_id", "address", "narrative", "model"],
    "properties": {
        "_id": {"bsonType": "string"},
        "address": {"bsonType": "string"},
        "alert_type": {"bsonType": ["string", "null"]},
        "category": {"bsonType": ["string", "null"]},
        "behaviour": {"bsonType": ["string", "null"]},
        "hop": {"bsonType": ["int", "null"]},
        "narrative": {"bsonType": "string", "minLength": 1},
        "model": {"bsonType": "string"},
        "placeholder": {"bsonType": "bool"},
        "validation": {"bsonType": ["object", "null"]},
    }}}


from pymongo.errors import OperationFailure


def ensure_collection(db, name: str, validator: dict, action: str = "error") -> None:
    if name in db.list_collection_names():
        try:
            db.command("collMod", name, validator=validator, validationLevel="moderate", validationAction=action)
        except OperationFailure as e:  # Atlas readWrite users cannot run collMod; the validator from creation stays
            print(f"  {name}: kept existing validator ({e.code})")
    else:
        db.create_collection(name, validator=validator, validationLevel="moderate", validationAction=action)


# ---------------------------------------------------------------- edges
def build_edges(con, edges_path: Path) -> pd.DataFrame:
    cols = [c[0] for c in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{edges_path.as_posix()}')").fetchall()]
    where = "WHERE bybit_lineage" if "bybit_lineage" in cols else ("WHERE incident_id = 'bybit'" if "incident_id" in cols else "")
    ts = "block_timestamp" if "block_timestamp" in cols else "ts"
    eid = ("edge_id" if "edge_id" in cols else
           f"tx_hash || ':' || CAST(ROW_NUMBER() OVER (PARTITION BY tx_hash ORDER BY source_table, from_address, "
           f"to_address, asset, amount) - 1 AS VARCHAR)")
    eth = ("eth_eq" if "eth_eq" in cols else
           f"CASE WHEN asset_symbol IN {ETHLIKE} THEN amount ELSE amount / {ETH_USD} END")
    return con.execute(f"""
      SELECT {eid} AS _id, tx_hash, from_address AS "from", to_address AS "to", CAST(hop AS INT) AS hop,
             {ts} AS ts, block_number, asset, asset_symbol AS symbol, amount, {eth} AS eth_eq, source_table,
             'bybit' AS incident_id
      FROM read_parquet('{edges_path.as_posix()}') {where}""").df()


# ---------------------------------------------------------------- wallet profiles
def build_profiles(con, args) -> list[dict]:
    wl, ed, sd, cf = (Path(args.watchlist).as_posix(), Path(args.edges).as_posix(),
                      Path(args.seeds).as_posix(), Path(args.contracts).as_posix())
    con.execute(f"CREATE OR REPLACE VIEW wl AS SELECT * FROM read_parquet('{wl}')")
    con.execute(f"CREATE OR REPLACE VIEW sd AS SELECT * FROM read_parquet('{sd}')")
    con.execute(f"CREATE OR REPLACE VIEW cf AS SELECT * FROM read_parquet('{cf}')")
    con.execute(f"""CREATE OR REPLACE VIEW ed AS
      SELECT *, CASE WHEN asset_symbol IN {ETHLIKE} THEN amount ELSE amount / {ETH_USD} END AS w
      FROM read_parquet('{ed}')""")
    base = con.execute("""
      WITH uni AS (SELECT address FROM wl UNION SELECT address FROM sd WHERE is_bybit_seed),
      i AS (SELECT to_address a, SUM(w) eth_in, COUNT(*) n_in, COUNT(DISTINCT from_address) n_senders,
                   MIN(block_timestamp) first_in, MIN(block_timestamp) FILTER (bybit_lineage) first_tainted
            FROM ed GROUP BY 1),
      o AS (SELECT from_address a, SUM(w) eth_out, COUNT(*) n_out, COUNT(DISTINCT to_address) n_recv,
                   MIN(block_timestamp) first_out, MAX(block_timestamp) last_out,
                   BOOL_OR(bybit_lineage) out_bybit FROM ed GROUP BY 1),
      lin AS (SELECT to_address a, BOOL_OR(bybit_lineage) in_bybit FROM ed GROUP BY 1)
      SELECT u.address, wl.risk_score, wl.hop, wl.ppr, wl.seed_category, wl.seed_source,
             COALESCE(wl.is_contract, cf.is_contract, FALSE) AS is_contract,
             s.address IS NOT NULL AS is_seed, COALESCE(s.is_bybit_seed, FALSE) AS is_bybit_seed,
             s.source AS list_source, s.list_date, s.category AS list_category,
             i.eth_in, i.n_in, i.n_senders, i.first_in, i.first_tainted,
             o.eth_out, o.n_out, o.n_recv, o.first_out, o.last_out,
             COALESCE(lin.in_bybit, FALSE) OR COALESCE(s.is_bybit_seed, FALSE) AS bybit_lineage
      FROM uni u LEFT JOIN wl USING (address) LEFT JOIN sd s USING (address) LEFT JOIN cf USING (address)
      LEFT JOIN i ON i.a = u.address LEFT JOIN o ON o.a = u.address LEFT JOIN lin ON lin.a = u.address
    """).df()

    # top 3 paths seed -> wallet over aggregated (from, to) pairs, time-respecting at the pair level
    paths = con.execute("""
      WITH p AS (SELECT from_address f, to_address t, SUM(w) w, MIN(block_timestamp) ts, MIN(hop) hop
                 FROM ed WHERE bybit_lineage GROUP BY 1, 2),
      s AS (SELECT address FROM sd WHERE is_bybit_seed),
      one AS (SELECT t AS address, [f, t] AS nodes, [w] AS eth_eq, [ts] AS first_ts, w AS score
              FROM p WHERE f IN (SELECT address FROM s) AND t NOT IN (SELECT address FROM s)),
      two AS (SELECT b.t AS address, [a.f, a.t, b.t] AS nodes, [a.w, b.w] AS eth_eq, [a.ts, b.ts] AS first_ts,
                     LEAST(a.w, b.w) AS score
              FROM p a JOIN p b ON a.t = b.f AND b.ts >= a.ts
              WHERE a.f IN (SELECT address FROM s) AND a.t NOT IN (SELECT address FROM s)
                AND b.t NOT IN (SELECT address FROM s) AND b.t <> a.f),
      allp AS (SELECT * FROM one UNION ALL SELECT * FROM two),
      r AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY address ORDER BY len(nodes), score DESC) rk FROM allp)
      SELECT address, nodes, eth_eq, first_ts FROM r WHERE rk <= 3""").df()
    path_map: dict[str, list] = {}
    for r in paths.itertuples(index=False):
        path_map.setdefault(r.address, []).append({
            "nodes": list(r.nodes), "hops": len(r.nodes) - 1,
            "eth_eq": [round(float(x), 6) for x in r.eth_eq],
            "first_ts": [pd.Timestamp(x).to_pydatetime() for x in r.first_ts], "source": "parquet"})
    # seeds: paths from the exploiter (hop 0 -> seed) are not paths into the subgraph; leave empty

    top_dest = con.execute("""
      SELECT from_address a, to_address t, SUM(w) w, COUNT(*) n,
             ROW_NUMBER() OVER (PARTITION BY from_address ORDER BY SUM(w) DESC) rk
      FROM ed GROUP BY 1, 2 QUALIFY rk <= 3""").df()
    dest_map: dict[str, list] = {}
    for r in top_dest.itertuples(index=False):
        d = {"address": r.t, "eth_eq": round(float(r.w), 6), "n": int(r.n)}
        if r.t in KNOWN_DEST:
            d["label"] = KNOWN_DEST[r.t]
        dest_map.setdefault(r.a, []).append(d)

    graph = None
    if args.graph_scores and Path(args.graph_scores).exists():
        graph = pd.read_parquet(args.graph_scores).drop_duplicates("address").set_index("address")
        print(f"graph scores: {len(graph):,} rows from {args.graph_scores}")
    gold_feat = None
    if args.wallet_features and Path(args.wallet_features).exists():
        gold_feat = pd.read_parquet(args.wallet_features)
        print(f"gold wallet features: {len(gold_feat):,} rows from {args.wallet_features}")
        gold_feat = {a: g.drop(columns=["address"]).to_dict("records") for a, g in gold_feat.groupby("address")}
    nb_paths = None
    if args.paths and Path(args.paths).exists():
        nb = pd.read_parquet(args.paths)
        nb_paths = {a: g.drop(columns=["address"]).head(3).to_dict("records") for a, g in nb.groupby("address")}
        print(f"Neo4j top paths: {len(nb_paths):,} wallets from {args.paths}")

    now = dt.datetime.now(dt.timezone.utc)
    docs = []
    for r in base.itertuples(index=False):
        eth_in = _f(r.eth_in)
        eth_out = _f(r.eth_out)
        out_in = (eth_out / eth_in) if eth_in and eth_out is not None else None
        dwell = None
        if pd.notna(r.first_in) and pd.notna(r.first_out) and r.first_out >= r.first_in:
            dwell = (r.first_out - r.first_in).total_seconds() / 60
        hop = int(r.hop) if pd.notna(r.hop) else 0
        risk = _f(r.risk_score) if pd.notna(r.risk_score) else (1.0 if r.is_seed else 0.0)
        n_recv = int(r.n_recv) if pd.notna(r.n_recv) else 0
        if r.is_seed:
            beh = "listed_seed"
        elif r.is_contract:
            beh = "contract"
        elif not n_recv:
            beh = "sink"
        elif out_in is not None and 0.95 <= out_in <= 1.05 and dwell is not None and dwell <= 60:
            beh = "pass_through"
        elif n_recv >= 5:
            beh = "fan_out"
        else:
            beh = "other"
        category = r.seed_category if isinstance(r.seed_category, str) else (r.list_category or "unknown")
        feats = {"risk_score": round(risk, 6), "hop": hop, "ppr": _f(r.ppr), "is_contract": bool(r.is_contract),
                 "seed_category": category, "seed_source": r.seed_source if isinstance(r.seed_source, str) else r.list_source,
                 "eth_eq_in": _r(eth_in), "eth_eq_out": _r(eth_out), "out_in": _r(out_in), "dwell_min": _r(dwell),
                 "n_in": _i(r.n_in), "n_out": _i(r.n_out), "n_senders": _i(r.n_senders), "n_receivers": n_recv,
                 "first_in_ts": _ts(r.first_in), "first_out_ts": _ts(r.first_out), "last_out_ts": _ts(r.last_out)}
        if graph is not None and r.address in graph.index:
            feats["graph"] = {k: _clean(v) for k, v in graph.loc[r.address].to_dict().items()}
        incidents = [{"incident_id": "bybit" if r.bybit_lineage else "other", "hop": hop, "risk_score": round(risk, 6),
                      "first_tainted_ts": _ts(r.first_tainted), "is_listed": bool(r.is_seed),
                      "list_source": r.list_source if isinstance(r.list_source, str) else None,
                      "list_date": r.list_date if isinstance(r.list_date, str) else None,
                      "category": category}]
        tp = (nb_paths or {}).get(r.address) or path_map.get(r.address, [])[:3]
        text = (f"hop {hop} {beh.replace('_', ' ')} wallet, {category.replace('_', ' ')} lineage"
                f"{' (Bybit)' if r.bybit_lineage else ''}. Received {_fmt(eth_in)} ETH-eq from {_i(r.n_senders) or 0} senders; "
                f"sent {_fmt(eth_out)} ETH-eq to {n_recv} receivers"
                + (f"; first forward after {dwell:.0f} min" if dwell is not None else "") + ".")
        dests = dest_map.get(r.address, [])
        if any("label" in d for d in dests):
            text += " Sent funds to " + ", ".join(d["label"] for d in dests if "label" in d) + "."
        doc = {"_id": r.address, "is_seed": bool(r.is_seed), "is_bybit_seed": bool(r.is_bybit_seed),
               "behaviour": beh, "features": feats, "incidents": incidents, "top_paths": tp,
               "top_destinations": dests, "profile_text": text, "updated_at": now}
        if gold_feat and r.address in gold_feat:
            doc["gold_features"] = [{k: _clean(v) for k, v in x.items()} for x in gold_feat[r.address]]
        docs.append(doc)
    return docs


def _f(x):
    return None if x is None or (isinstance(x, float) and math.isnan(x)) or pd.isna(x) else float(x)


def _r(x, n=6):
    return None if x is None else round(float(x), n)


def _i(x):
    return None if x is None or pd.isna(x) else int(x)


def _ts(x):
    return None if x is None or pd.isna(x) else pd.Timestamp(x).tz_convert("UTC").to_pydatetime()


def _fmt(x):
    return "0" if not x else f"{x:,.2f}"


def _clean(v):
    if v is pd.NaT:
        return None
    if isinstance(v, (pd.Timestamp,)):
        return v.to_pydatetime()
    if hasattr(v, "item"):
        v = v.item()
    if isinstance(v, float) and math.isnan(v):
        return None
    return v


# ---------------------------------------------------------------- explanations placeholders
def seed_placeholders(db, n_top: int = 8) -> int:
    ex = db.explanations
    if ex.count_documents({"placeholder": {"$ne": True}}) > 0:
        print("explanations: real docs present (W6), placeholders not touched")
        return 0
    ex.delete_many({"placeholder": True})
    router = next(iter(KNOWN_DEST))
    picks = list(db.wallet_profiles.find({"is_seed": False, "features.hop": 1, "behaviour": {"$ne": "contract"}})
                 .sort("features.risk_score", -1).limit(n_top))
    picks += list(db.wallet_profiles.find({"top_destinations.address": router, "is_seed": False})
                  .sort("features.eth_eq_in", -1).limit(6))
    seen, docs = set(), []
    now = dt.datetime.now(dt.timezone.utc)
    for p in picks:
        if p["_id"] in seen:
            continue
        seen.add(p["_id"])
        f = p["features"]
        a = p["_id"]
        short = f"{a[:6]}…{a[-4:]}"
        nar = (f"Wallet {short} sits at hop {f['hop']} of the Bybit lineage with risk score {f['risk_score']:.3f}. "
               f"It received {_fmt(f['eth_eq_in'])} ETH-eq from {f['n_senders'] or 0} senders and sent "
               f"{_fmt(f['eth_eq_out'])} ETH-eq to {f['n_receivers']} receivers")
        if f.get("dwell_min") is not None:
            nar += f", first forwarding {f['dwell_min']:.0f} minutes after its first inflow"
        nar += "."
        if f.get("out_in") is not None:
            nar += f" Out/in ratio is {f['out_in']:.3f}."
        for d in p.get("top_destinations", []):
            if d["address"] == router:
                nar += (f" It sent {_fmt(d['eth_eq'])} ETH-eq to {router[:6]}…{router[-4:]}, labelled THORChain router "
                        f"on public explorers, a cross-chain bridge to Bitcoin.")
        docs.append({"_id": f"placeholder:{a}", "address": a, "alert_type": None,
                     "category": f.get("seed_category"), "behaviour": p["behaviour"], "hop": int(f["hop"]),
                     "incident_id": "bybit", "narrative": nar,
                     "facts": {k: f.get(k) for k in ("risk_score", "eth_eq_in", "eth_eq_out", "out_in", "dwell_min",
                                                     "n_senders", "n_receivers")},
                     "model": "template (placeholder, W5)", "placeholder": True,
                     "validation": {"numbers_from": "wallet_profiles", "checked": True},
                     "created_at": now})
    if docs:
        ex.insert_many(docs)
    print(f"explanations: seeded {len(docs)} placeholder docs")
    return len(docs)


# ---------------------------------------------------------------- sizes
def print_sizes(db) -> float:
    total = 0.0
    print(f"{'collection':<18}{'docs':>9}{'data MB':>10}{'storage MB':>12}{'index MB':>10}")
    for c in ["wallet_profiles", "edges_bybit", "alerts", "explanations"]:
        s = db.command("collStats", c)
        mb = lambda k: s.get(k, 0) / 1e6  # noqa: E731
        total += max(mb("size"), mb("storageSize")) + mb("totalIndexSize")
        print(f"{c:<18}{s['count']:>9,}{mb('size'):>10.2f}{mb('storageSize'):>12.2f}{mb('totalIndexSize'):>10.2f}")
    print(f"total data + indexes: {total:.2f} MB (cap {M0_CAP_MB} MB) -> {'OK' if total < M0_CAP_MB else 'OVER CAP'}")
    return total


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--watchlist", default=str(first_existing(GOLD / "watchlist.parquet", PQ / "watchlist.parquet")))
    ap.add_argument("--edges", default=str(first_existing(GOLD / "hop_edges_bybit.parquet", PQ / "subgraph_edges.parquet")))
    ap.add_argument("--seeds", default=str(PQ / "seeds.parquet"))
    ap.add_argument("--contracts", default=str(PQ / "contract_flags.parquet"))
    ap.add_argument("--graph-scores", default=str(GOLD / "graph_scores.parquet"))
    ap.add_argument("--wallet-features", default=str(GOLD / "wallet_features.parquet"))
    ap.add_argument("--paths", default=str(GOLD / "top_paths.parquet"), help="optional Neo4j paths (address, ...)")
    ap.add_argument("--setup-only", action="store_true", help="only create collections, validators, indexes")
    args = ap.parse_args()

    db = get_db("writer")
    db.client.admin.command("ping")
    for name, v in [("wallet_profiles", V_WALLET), ("edges_bybit", V_EDGE), ("alerts", V_ALERT), ("explanations", V_EXPL)]:
        ensure_collection(db, name, v)

    # alerts indexes (W4 writes the docs)
    al = db.alerts
    # same name as src/streaming/spark_score_stream.py uses, so either side can create it first
    existing = {tuple(ix["key"].items()): ix["name"] for ix in al.list_indexes()}
    if (("tx_hash", 1), ("address", 1), ("alert_type", 1)) not in existing:
        al.create_index([("tx_hash", 1), ("address", 1), ("alert_type", 1)], unique=True, name="uniq_tx_address_type")
    for legacy in ("ttl_ingested_14d",):
        if legacy in existing.values():
            al.drop_index(legacy)
    al.create_index([("event_time", 1)], name="event_time")
    # TTL on written_at (wall-clock insert time set by the streaming sink). event_time of a replay is
    # historical (2025), so a TTL on event_time would delete replayed alerts at once.
    al.create_index([("written_at", 1)], expireAfterSeconds=TTL_DAYS * 86400, name="ttl_written_at_14d")
    al.create_index([("alert_type", 1), ("event_time", 1)], name="type_time")
    al.create_index([("address", 1)], name="address")
    db.explanations.create_index([("address", 1)], name="address")
    db.explanations.create_index([("placeholder", 1)], name="placeholder")
    if args.setup_only:
        print_sizes(db)
        return

    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    print(f"inputs: watchlist={args.watchlist}\n        edges={args.edges}\n        seeds={args.seeds}")

    edges = build_edges(con, Path(args.edges))
    edocs = edges.to_dict("records")
    for d in edocs:
        d["ts"] = pd.Timestamp(d["ts"]).tz_convert("UTC").to_pydatetime()
        d["block_number"] = int(d["block_number"])
        d["hop"] = int(d["hop"])
    db.edges_bybit.delete_many({})
    db.edges_bybit.insert_many(edocs, ordered=False)
    db.edges_bybit.create_index([("from", 1)], name="from")
    db.edges_bybit.create_index([("to", 1)], name="to")
    db.edges_bybit.create_index([("ts", 1)], name="ts")
    print(f"edges_bybit: {len(edocs):,} docs ({edges._id.nunique():,} distinct edge_id)")

    pdocs = build_profiles(con, args)
    db.wallet_profiles.delete_many({})
    for i in range(0, len(pdocs), 2000):
        db.wallet_profiles.insert_many(pdocs[i:i + 2000], ordered=False)
    db.wallet_profiles.create_index([("features.risk_score", -1)], name="risk")
    db.wallet_profiles.create_index([("is_bybit_seed", 1)], name="is_bybit_seed")
    db.wallet_profiles.create_index([("features.hop", 1), ("behaviour", 1)], name="hop_behaviour")
    db.wallet_profiles.create_index([("top_destinations.address", 1)], name="top_dest")
    print(f"wallet_profiles: {len(pdocs):,} docs")

    seed_placeholders(db)
    print_sizes(db)


if __name__ == "__main__":
    main()
