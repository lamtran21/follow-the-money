"""Load gold hop edges into Neo4j using the model in docs/advisor_memo.md Section 4.

Model
  (:Wallet {address, is_contract, is_hub, hop_min, eth_eq_in, eth_eq_out})  extra labels :Seed, :Exit
  (:Incident {id, name, date})
  (:Wallet)-[:SENT {eth_eq, n, first_ts, last_ts, hop, incident}]->(:Wallet)   one per (from, to, incident)
  (:Wallet:Seed)-[:PART_OF {source}]->(:Incident)

Input: a hop-edge Parquet file or directory (default data/parquet/subgraph_edges.parquet; later
data/gold/hop_edges/ from W1). Columns used: from_address, to_address, block_timestamp, hop, and
either eth_eq or (asset_symbol, amount). incident_id is taken from the file when present. When it is
absent, bybit_lineage = true edges get 'bybit' and the other edges get the list of the seed that
starts their lineage ('ofac_sdn' or 'scamsniffer'). Files with neither column load as 'bybit'.

Writes are batched UNWIND + MERGE, so a re-run changes nothing. The script prints node and
relationship counts and refuses to load above the AuraDB Free caps (200k nodes / 400k rels) unless
--prune is given. --prune applies the memo Section 3 rule: hop >= 3 edges are kept only when the
receiving wallet has >= 1 ETH-eq of taint.

Usage
  python src/graph/load_neo4j.py [--edges PATH] [--incident-id bybit] [--prune] [--wipe] [--dry-run]
"""
from __future__ import annotations

import argparse
import os
import time
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
PQ = ROOT / "data" / "parquet"
ETH_USD = 2500.0  # same fixed assumption as score_graph.py when the input has no eth_eq column
ETHLIKE = ("ETH", "WETH", "stETH", "wstETH", "mETH", "cmETH")
AURA_FREE_NODES, AURA_FREE_RELS = 200_000, 400_000
INCIDENTS = {  # id -> (name, date); dates from docs/advisor_memo.md Section 3 and seeds.parquet
    "bybit": ("Bybit hack (Lazarus / TraderTraitor)", "2025-02-21"),
    "bybit_q1": ("Bybit hack, gold run to 2025-04-01 (hops 1-3, Dataproc)", "2025-02-21"),
    "phemex": ("Phemex hot-wallet hack", "2025-01-23"),
    "infini": ("Infini stablecoin neobank hack", "2025-02-24"),
    "ofac_sdn": ("OFAC SDN ETH addresses (list, pulled 2026-11-15)", None),
    "scamsniffer": ("ScamSniffer scam address list", None),
}
SOURCE_TO_INCIDENT = {"fbi_ic3_psa250226": "bybit", "public_reporting_onchain_verified": "bybit",
                      "ofac_sdn": "ofac_sdn", "scamsniffer": "scamsniffer"}


def load_env() -> None:
    env = ROOT / ".env"
    if env.exists():
        for line in env.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                if v.strip() and not os.environ.get(k.strip()):
                    os.environ[k.strip()] = v.strip()


def driver():
    from neo4j import GraphDatabase
    load_env()
    return GraphDatabase.driver(os.environ["NEO4J_URI"],
                                auth=(os.environ.get("NEO4J_USER", "neo4j"), os.environ["NEO4J_PASSWORD"]))


def read_edges(path: Path, default_incident: str) -> pd.DataFrame:
    src = (path / "**" / "*.parquet").as_posix() if path.is_dir() else path.as_posix()
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"CREATE VIEW raw AS SELECT * FROM read_parquet('{src}', hive_partitioning = true)")
    cols = {r[0] for r in con.execute("DESCRIBE raw").fetchall()}
    eth = ("eth_eq" if "eth_eq" in cols else
           f"CASE WHEN asset_symbol IN {ETHLIKE} THEN amount ELSE amount / {ETH_USD} END")
    if "incident_id" in cols:
        inc = "incident_id"
    elif "bybit_lineage" in cols:
        # non-Bybit lineage: hop 1 edges start at an OFAC/ScamSniffer seed; hop 2 edges inherit the
        # list of the seed that paid their sender at hop 1
        seeds = (PQ / "seeds.parquet").as_posix()
        con.execute(f"""CREATE VIEW lin AS
          SELECT e.to_address AS address, MIN(CASE s.source WHEN 'ofac_sdn' THEN 'ofac_sdn'
                 WHEN 'scamsniffer' THEN 'scamsniffer' END) AS inc
          FROM raw e JOIN read_parquet('{seeds}') s ON e.from_address = s.address
          WHERE e.hop = 1 AND NOT e.bybit_lineage GROUP BY 1""")
        con.execute(f"""CREATE VIEW seedinc AS SELECT address, MIN(CASE source WHEN 'ofac_sdn' THEN 'ofac_sdn'
                 WHEN 'scamsniffer' THEN 'scamsniffer' ELSE 'bybit' END) AS inc
                 FROM read_parquet('{seeds}') GROUP BY 1""")
        inc = ("CASE WHEN bybit_lineage THEN 'bybit' ELSE COALESCE((SELECT inc FROM seedinc WHERE address = raw.from_address),"
               f" (SELECT inc FROM lin WHERE address = raw.from_address), '{default_incident}') END")
    else:
        inc = f"'{default_incident}'"
    return con.execute(f"""
      SELECT lower(from_address) AS src, lower(to_address) AS dst, {inc} AS incident,
             SUM({eth}) AS eth_eq, COUNT(*) AS n,
             strftime(MIN(block_timestamp), '%Y-%m-%dT%H:%M:%SZ') AS first_ts,
             strftime(MAX(block_timestamp), '%Y-%m-%dT%H:%M:%SZ') AS last_ts, MIN(hop) AS hop
      FROM raw WHERE from_address IS NOT NULL AND to_address IS NOT NULL GROUP BY 1, 2, 3""").df()


def prune_hop3(rel: pd.DataFrame) -> pd.DataFrame:
    taint = rel[rel.hop >= 3].groupby(["dst", "incident"]).eth_eq.sum()
    keep = set(taint[taint >= 1.0].index)
    mask = (rel.hop < 3) | pd.Series([(d, i) in keep for d, i in zip(rel.dst, rel.incident)], index=rel.index)
    print(f"prune: hop>=3 edges {int((rel.hop >= 3).sum()):,} -> {int(((rel.hop >= 3) & mask).sum()):,}")
    return rel[mask]


def build_nodes(rel: pd.DataFrame, seeds: pd.DataFrame, exits: pd.DataFrame | None) -> pd.DataFrame:
    addrs = pd.Index(pd.unique(pd.concat([rel.src, rel.dst]))).rename("address")
    nodes = pd.DataFrame(index=addrs)
    cf = pd.read_parquet(PQ / "contract_flags.parquet").set_index("address")["is_contract"]
    hubs = set(pd.read_parquet(PQ / "hop1_hubs.parquet").address) if (PQ / "hop1_hubs.parquet").exists() else set()
    nodes["is_contract"] = nodes.index.map(cf).fillna(False).astype(bool)
    nodes["is_hub"] = nodes.index.isin(hubs)
    nodes["hop_min"] = rel.groupby("dst").hop.min().reindex(nodes.index)
    seed_set = set(seeds.address)
    nodes["is_seed"] = nodes.index.isin(seed_set)
    nodes.loc[nodes.is_seed, "hop_min"] = 0
    nodes["hop_min"] = nodes.hop_min.fillna(0).astype(int)
    nodes["eth_eq_in"] = rel.groupby("dst").eth_eq.sum().reindex(nodes.index).fillna(0.0)
    nodes["eth_eq_out"] = rel.groupby("src").eth_eq.sum().reindex(nodes.index).fillna(0.0)
    nodes["exit_name"] = None
    nodes["exit_category"] = None
    if exits is not None:
        ex = exits.assign(address=exits.address.str.lower()).drop_duplicates("address").set_index("address")
        hit = nodes.index.intersection(ex.index)
        for col_out, col_in in (("exit_name", "name"), ("exit_category", "category")):
            if col_in in ex.columns:
                nodes.loc[hit, col_out] = ex.loc[hit, col_in].astype(str).values
        nodes["is_exit"] = nodes.index.isin(ex.index)
    else:
        nodes["is_exit"] = False
    return nodes.reset_index()


def batches(df: pd.DataFrame, size: int):
    recs = df.to_dict("records")
    for i in range(0, len(recs), size):
        yield recs[i:i + size]


def write(drv, nodes, rel, seeds, batch: int, wipe: bool) -> None:
    t0 = time.time()
    lap = lambda step: print(f"  {step}: {time.time() - t0:.1f} s")
    with drv.session() as s:
        if wipe:
            s.run("MATCH (n) CALL { WITH n DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS").consume()
        s.run("CREATE CONSTRAINT wallet_address IF NOT EXISTS FOR (w:Wallet) REQUIRE w.address IS UNIQUE").consume()
        s.run("CREATE CONSTRAINT incident_id IF NOT EXISTS FOR (i:Incident) REQUIRE i.id IS UNIQUE").consume()
        # no index on SENT.incident: MERGE would seek it (3 values, ~9k rels) and run ~70x slower
        s.run("DROP INDEX sent_incident IF EXISTS").consume()
        s.run("CALL db.awaitIndexes(300)").consume()
        lap("wipe + constraints")
        incs = sorted(set(rel.incident) | set(seeds.incident))
        s.run("UNWIND $rows AS r MERGE (i:Incident {id: r.id}) SET i.name = r.name, i.date = r.date",
              rows=[{"id": i, "name": INCIDENTS.get(i, (i, None))[0], "date": INCIDENTS.get(i, (i, None))[1]}
                    for i in incs]).consume()
        q_nodes = """UNWIND $rows AS r MERGE (w:Wallet {address: r.address})
          SET w.is_contract = r.is_contract, w.is_hub = coalesce(w.is_hub, false) OR r.is_hub,
              w.hop_min = CASE WHEN w.hop_min IS NULL OR r.hop_min < w.hop_min THEN r.hop_min ELSE w.hop_min END,
              w.eth_eq_in = coalesce(w.eth_eq_in, r.eth_eq_in), w.eth_eq_out = coalesce(w.eth_eq_out, r.eth_eq_out)
          FOREACH (_ IN CASE WHEN r.is_seed THEN [1] ELSE [] END | SET w:Seed)
          FOREACH (_ IN CASE WHEN r.is_exit THEN [1] ELSE [] END |
                   SET w:Exit, w.exit_name = r.exit_name, w.exit_category = r.exit_category)"""
        for b in batches(nodes, batch):
            s.run(q_nodes, rows=b).consume()
        lap(f"{len(nodes):,} Wallet nodes")
        q_rel = """UNWIND $rows AS r
          MATCH (a:Wallet {address: r.src}) MATCH (b:Wallet {address: r.dst})
          MERGE (a)-[e:SENT {incident: r.incident}]->(b)
          SET e.eth_eq = r.eth_eq, e.n = r.n, e.first_ts = datetime(r.first_ts),
              e.last_ts = datetime(r.last_ts), e.hop = r.hop"""
        for b in batches(rel, batch):
            s.run(q_rel, rows=b).consume()
        lap(f"{len(rel):,} SENT rels")
        q_seed = """UNWIND $rows AS r MATCH (w:Wallet:Seed {address: r.address}) MATCH (i:Incident {id: r.incident})
          MERGE (w)-[p:PART_OF]->(i) SET p.source = r.source"""
        in_graph = seeds[seeds.address.isin(set(nodes.address))]
        for b in batches(in_graph[["address", "incident", "source"]], batch):
            s.run(q_seed, rows=b).consume()
        lap("PART_OF rels")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--edges", default=str(PQ / "subgraph_edges.parquet"), help="hop-edge Parquet file or directory")
    ap.add_argument("--incident-id", default="bybit", help="incident used when the file has no incident column")
    ap.add_argument("--exits", default=str(ROOT / "data" / "labels" / "exits.csv"))
    ap.add_argument("--max-nodes", type=int, default=AURA_FREE_NODES)
    ap.add_argument("--max-rels", type=int, default=AURA_FREE_RELS)
    ap.add_argument("--prune", action="store_true", help="drop hop>=3 edges into wallets with < 1 ETH-eq taint")
    ap.add_argument("--batch", type=int, default=5000)
    ap.add_argument("--wipe", action="store_true", help="delete every node first (local testing)")
    ap.add_argument("--dry-run", action="store_true", help="print counts only")
    a = ap.parse_args()

    t0 = time.time()
    rel = read_edges(Path(a.edges), a.incident_id)
    seeds = pd.read_parquet(PQ / "seeds.parquet")
    seeds = seeds.assign(address=seeds.address.str.lower(),
                         incident=seeds.source.map(SOURCE_TO_INCIDENT).fillna(a.incident_id))
    exits = pd.read_csv(a.exits) if Path(a.exits).exists() else None
    print(f"edges file: {a.edges}; exits file: {'found' if exits is not None else 'not found, no :Exit labels'}")
    if a.prune:
        rel = prune_hop3(rel)
    nodes = build_nodes(rel, seeds, exits)
    n_inc = len(set(rel.incident) | set(seeds.incident))
    n_part = int(seeds.address.isin(set(nodes.address)).sum())
    tot_nodes, tot_rels = len(nodes) + n_inc, len(rel) + n_part
    print(f"to load: {len(nodes):,} Wallet ({int(nodes.is_seed.sum())} Seed, {int(nodes.is_exit.sum())} Exit, "
          f"{int(nodes.is_contract.sum())} contract) + {n_inc} Incident = {tot_nodes:,} nodes; "
          f"{len(rel):,} SENT + {n_part} PART_OF = {tot_rels:,} rels")
    print("SENT per incident:", rel.incident.value_counts().to_dict())
    if tot_nodes > a.max_nodes or tot_rels > a.max_rels:
        raise SystemExit(f"refusing to load: above cap ({a.max_nodes:,} nodes / {a.max_rels:,} rels). "
                         + ("Pruning was applied and is not enough." if a.prune else "Re-run with --prune."))
    if a.dry_run:
        return
    with driver() as drv:
        write(drv, nodes, rel, seeds, a.batch, a.wipe)
        with drv.session() as s:
            nn = s.run("MATCH (n) RETURN count(n) AS c").single()["c"]
            nr = s.run("MATCH ()-[r]->() RETURN count(r) AS c").single()["c"]
            lab = s.run("MATCH (n) UNWIND labels(n) AS l RETURN l, count(*) AS c ORDER BY l").data()
            typ = s.run("MATCH ()-[r]->() RETURN type(r) AS t, count(*) AS c ORDER BY t").data()
    print(f"in database: {nn:,} nodes, {nr:,} rels; labels {lab}; types {typ}")
    print(f"load time: {time.time() - t0:.1f} s")


if __name__ == "__main__":
    main()
