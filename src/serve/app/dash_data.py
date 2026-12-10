"""Data access for the dashboard: MongoDB (alerts, profiles), Neo4j (paths), Parquet/CSV fallbacks."""
from __future__ import annotations

import json
import re
import os
import sys
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from src.serve.mongo_conn import load_env, mongo_uri  # noqa: E402

load_env()
PQ = ROOT / "data" / "parquet"
EDA = ROOT / "data" / "eda"
GOLD = ROOT / "data" / "gold"
ETH_USD = 2500.0
ETHLIKE = {"ETH", "WETH", "stETH", "wstETH", "mETH", "cmETH"}
THORCHAIN = "0xd37bbe5744d730a1d98d8dc97c42f0ca46ad7146"


# ---------------------------------------------------------------- MongoDB
@st.cache_resource(show_spinner=False)
def _mongo_client():
    from pymongo import MongoClient

    c = MongoClient(mongo_uri("reader"), serverSelectionTimeoutMS=2500, tz_aware=True)
    c.admin.command("ping")
    return c


def mongo_db():
    """Return the aml database, or None when MongoDB is unreachable."""
    try:
        return _mongo_client()["aml"]
    except Exception:  # noqa: BLE001
        _mongo_client.clear()
        return None


def alerts_df(db, match: dict, limit: int = 20000) -> pd.DataFrame:
    proj = {"_id": 1, "tx_hash": 1, "address": 1, "alert_type": 1, "source": 1, "event_time": 1,
            "written_at": 1, "latency_s": 1, "ingest_to_write_s": 1, "amount": 1, "asset_symbol": 1,
            "counterparty": 1, "matched_side": 1, "watchlist.risk_score": 1, "watchlist.hop": 1, "loaded_by": 1}
    rows = list(db.alerts.find(match, proj).sort("written_at", -1).limit(limit))
    if not rows:
        return pd.DataFrame()
    df = pd.json_normalize(rows)
    for c in ("event_time", "written_at"):
        if c in df:
            df[c] = pd.to_datetime(df[c], utc=True)
    return df


def q6_pipeline(name: str = "q6_windows") -> list:
    from src.serve.run_mql_queries import pipelines

    return pipelines("q6_alert_windows.js")[name][1]


# ---------------------------------------------------------------- files
@st.cache_data(show_spinner=False)
def csv(name: str) -> pd.DataFrame:
    p = EDA / name
    return pd.read_csv(p) if p.exists() else pd.DataFrame()


@st.cache_data(show_spinner=False)
def watchlist() -> pd.DataFrame:
    p = GOLD / "watchlist.parquet"
    return pd.read_parquet(p if p.exists() else PQ / "watchlist.parquet")


@st.cache_data(show_spinner=False)
def seeds() -> pd.DataFrame:
    return pd.read_parquet(PQ / "seeds.parquet")


@st.cache_data(show_spinner=False)
def pair_edges() -> pd.DataFrame:
    """Aggregated (from, to) pairs of the kept Bybit-lineage edges with ETH-eq."""
    e = pd.read_parquet(PQ / "subgraph_edges.parquet")
    e = e[e.bybit_lineage]
    e["eth_eq"] = e.amount.where(e.asset_symbol.isin(ETHLIKE), e.amount / ETH_USD)
    return (e.groupby(["from_address", "to_address"])
             .agg(eth_eq=("eth_eq", "sum"), n=("tx_hash", "size"), first_ts=("block_timestamp", "min"),
                  hop=("hop", "min")).reset_index())


@st.cache_data(show_spinner=False)
def hourly_fanout() -> pd.DataFrame:
    """Transfers and ETH-eq per hour after the exploit, by hop (kept Bybit edges)."""
    e = pd.read_parquet(PQ / "subgraph_edges.parquet")
    e = e[e.bybit_lineage].copy()
    e["eth_eq"] = e.amount.where(e.asset_symbol.isin(ETHLIKE), e.amount / ETH_USD)
    e["day"] = e.block_timestamp.dt.tz_convert("UTC").dt.floor("D")
    return e.groupby(["day", "hop"]).agg(transfers=("tx_hash", "size"), eth_eq=("eth_eq", "sum")).reset_index()


def results_files() -> list[Path]:
    d = ROOT / "queries" / "results"
    return sorted(p for p in d.glob("*") if p.is_file()) if d.exists() else []


def read_json(p: Path):
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None


# ---------------------------------------------------------------- graph paths
def neo4j_paths(address: str, limit: int = 40) -> pd.DataFrame | None:
    """Edges on paths Seed -> ... -> address (<= 2 hops, Bybit) plus the address's outflows, from Neo4j.
    Returns None when Neo4j is not configured or unreachable."""
    uri = os.environ.get("NEO4J_URI")
    if not uri:
        return None
    try:
        from neo4j import GraphDatabase

        drv = GraphDatabase.driver(uri, auth=(os.environ.get("NEO4J_USER", "neo4j"), os.environ.get("NEO4J_PASSWORD", "")),
                                   connection_timeout=3, max_transaction_retry_time=3)
        q_in = """
          MATCH p = (s:Seed)-[:SENT*1..2]->(w:Wallet {address: $a})
          WHERE all(r IN relationships(p) WHERE r.incident = 'bybit')
          WITH p, reduce(m = 1e18, r IN relationships(p) | CASE WHEN r.eth_eq < m THEN r.eth_eq ELSE m END) AS flow
          ORDER BY length(p), flow DESC LIMIT $lim
          UNWIND relationships(p) AS r
          RETURN DISTINCT startNode(r).address AS from_address, endNode(r).address AS to_address,
                 r.eth_eq AS eth_eq, r.n AS n, r.hop AS hop"""
        q_out = """
          MATCH (w:Wallet {address: $a})-[r:SENT]->(b:Wallet) WHERE r.incident = 'bybit'
          RETURN w.address AS from_address, b.address AS to_address, r.eth_eq AS eth_eq, r.n AS n, r.hop AS hop
          ORDER BY r.eth_eq DESC LIMIT 15"""
        with drv.session() as s:
            rows = s.run(q_in, a=address, lim=limit).data() + s.run(q_out, a=address).data()
        drv.close()
        return pd.DataFrame(rows).drop_duplicates(["from_address", "to_address"]) if rows else pd.DataFrame(
            columns=["from_address", "to_address", "eth_eq", "n", "hop"])
    except Exception:  # noqa: BLE001
        return None


def parquet_paths(address: str, limit: int = 40) -> pd.DataFrame:
    """Same shape as neo4j_paths, computed from the Parquet subgraph."""
    p = pair_edges()
    sd = set(seeds().query("is_bybit_seed").address)
    inc = p[p.to_address == address]
    one = inc[inc.from_address.isin(sd)]
    mids = inc[~inc.from_address.isin(sd)]
    two = p[p.to_address.isin(mids.from_address) & p.from_address.isin(sd)]
    two = two.sort_values("eth_eq", ascending=False).head(limit)
    keep_mid = mids[mids.from_address.isin(two.to_address)]
    out = p[p.from_address == address].sort_values("eth_eq", ascending=False).head(15)
    parts = [one.sort_values("eth_eq", ascending=False).head(limit), keep_mid, two, out]
    return pd.concat(parts).drop_duplicates(["from_address", "to_address"])


# ---------------------------------------------------------------- live heartbeat
_BLOCK_RE = re.compile(r"block (\d+) \[head\]: (\d+) txs -> (\d+) ETH \+ (\d+) token edges \(lag ([\d.]+)s\)")


def listener_status(path: Path | None = None) -> dict | None:
    """Latest head block and the HEALTH counters from the live listener log (tail only)."""
    p = path or ROOT / "data" / "stream" / "demo_listener.log"
    if not p.exists():
        return None
    with p.open("rb") as f:
        f.seek(0, 2)
        f.seek(max(0, f.tell() - 16000))
        lines = f.read().decode("utf-8", "replace").splitlines()
    out: dict = {"log_mtime": p.stat().st_mtime}
    for ln in reversed(lines):
        if "block" not in out:
            m = _BLOCK_RE.search(ln)
            if m:
                out["block"] = dict(number=int(m[1]), txs=int(m[2]), eth=int(m[3]), token=int(m[4]), lag_s=float(m[5]))
        if "health" not in out and "HEALTH " in ln:
            try:
                out["health"] = json.loads(ln.split("HEALTH ", 1)[1])
            except Exception:  # noqa: BLE001
                pass
        if "block" in out and "health" in out:
            break
    return out


def spark_batches(db, since) -> pd.DataFrame:
    """Live Spark micro-batches (stream_metrics, query = archive) written since `since`."""
    rows = list(db.stream_metrics.find({"source": "live", "query": "archive", "written_at": {"$gte": since}},
                                       {"n_edges": 1, "written_at": 1}))
    if not rows:
        return pd.DataFrame(columns=["n_edges", "written_at"])
    df = pd.DataFrame(rows)
    df["written_at"] = pd.to_datetime(df.written_at, utc=True)
    return df
