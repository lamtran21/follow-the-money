"""Weighted personalized PageRank over the Neo4j wallet graph; writes `ppr` and `risk` to (:Wallet).

Restart weighting (findings F19): each seed's restart bias = severity x ETH-eq it sent in the graph
(severity hack_proceeds 1.0, sanctions 1.0, scam 0.5; floor 1e-3, the same rule as score_graph.py).
GDS 2.13 (local plugin) takes only unweighted source nodes, so mode gds adds a virtual restart node
to the projection (see run_gds). Mode aura passes [nodeId, bias] pairs, which newer GDS versions on
Aura Graph Analytics document as node-bias pairs; if the session rejects them, run --mode networkx.
Edge weight = SENT.eth_eq summed per (from, to) over incidents. Damping 0.85.

Scores: `ppr` = PageRank share (score / sum of scores, so the modes are comparable), `risk` = 1.0 for
seeds and the percentile rank of ppr among non-seeds (the score_graph.py rule).

Modes
  gds       in-database GDS (local Docker ftm-neo4j or self-managed Neo4j with the GDS plugin)
  aura      Aura Graph Analytics serverless session (GdsSessions; AURA_CLIENT_ID / AURA_CLIENT_SECRET
            from .env). It projects the AuraDB graph remotely, runs PageRank and writes back to AuraDB.
            Written against graphdatascience 2.5; not run yet (no Aura credentials during the build).
  networkx  fallback: pulls the SENT graph from Neo4j, runs nx.pagerank with the score_graph.py settings
            and writes the scores back
  compare   runs gds and networkx, writes the gds scores, reports the top-20 overlaps

Output: data/gold/graph_scores.parquet (top-k wallets by ppr, default k = 1000)

Usage
  python src/graph/pagerank_gds.py --mode compare [--top-k 1000]
"""
from __future__ import annotations

import argparse
import os
import time
from datetime import timedelta
from pathlib import Path

import networkx as nx
import pandas as pd

from load_neo4j import ROOT, PQ, driver, load_env

SEVERITY = {"hack_proceeds": 1.0, "sanctions": 1.0, "scam": 0.5}  # as in score_graph.py
ALPHA, MAX_ITER, TOL = 0.85, 200, 1e-10
GRAPH = "ftm_ppr"
OUT = ROOT / "data" / "gold" / "graph_scores.parquet"

Q_NODES = """MATCH (w:Wallet) OPTIONAL MATCH (w)-[r:SENT]->()
  RETURN id(w) AS node_id, w.address AS address, w:Seed AS is_seed, w.is_contract AS is_contract,
         w.hop_min AS hop_min, count(r) AS out_degree, coalesce(sum(r.eth_eq), 0.0) AS eth_eq_out"""
Q_EDGES = """MATCH (a:Wallet)-[r:SENT]->(b:Wallet)
  RETURN a.address AS src, b.address AS dst, sum(r.eth_eq) AS w"""
Q_WRITE = """UNWIND $rows AS r MATCH (w:Wallet {address: r.address})
  SET w.ppr = r.ppr, w.risk = r.risk, w.ppr_method = $method"""


def restart_bias(nodes: pd.DataFrame) -> pd.DataFrame:
    seeds = pd.read_parquet(PQ / "seeds.parquet")
    cat = seeds.assign(address=seeds.address.str.lower()).drop_duplicates("address").set_index("address").category
    s = nodes[nodes.is_seed].copy()
    s["bias"] = [SEVERITY[cat[a]] * max(o, 1e-3) for a, o in zip(s.address, s.eth_eq_out)]
    return s[["node_id", "address", "bias"]]


def finish(nodes: pd.DataFrame, score: pd.Series) -> pd.DataFrame:
    df = nodes.copy()
    df["score"] = df.address.map(score).fillna(0.0)
    df["ppr"] = df.score / df.score.sum()
    ns = ~df.is_seed
    df.loc[ns, "risk"] = df.loc[ns, "ppr"].rank(pct=True)
    df.loc[df.is_seed, "risk"] = 1.0
    df["is_conduit"] = ns & ~df.is_contract.fillna(False) & (df.out_degree > 0)  # F19 conduit rule
    return df


def run_gds(drv, nodes, bias) -> pd.Series:
    """In-database GDS with a virtual restart node.

    GDS 2.13 (the version the neo4j:5 plugin installs) accepts only plain node ids in `sourceNodes`;
    [node, bias] pairs fail to parse. The projection therefore adds one virtual node R (it exists only
    in the in-memory graph) with an edge R -> seed of weight = bias for every seed, and runs PageRank
    with sourceNodes = [R]. Every walk restarts at R and leaves R in one step, split over the seeds in
    proportion to bias. On the wallet nodes this gives scores a * (1 - a) * (I - aP)^-1 p, which is the
    personalized PageRank with restart vector p up to one constant factor. R is dropped and the rest
    renormalised, so ppr equals the per-seed-weighted PPR exactly.
    """
    rid = int(nodes.node_id.max()) + 1_000_000  # an id no Wallet uses
    with drv.session() as s:
        s.run("CALL gds.graph.drop($g, false) YIELD graphName RETURN graphName", g=GRAPH).consume()
        p = s.run("""CALL {
                       MATCH (a:Wallet) OPTIONAL MATCH (a)-[r:SENT]->(b:Wallet)
                       RETURN id(a) AS s, id(b) AS t, sum(r.eth_eq) AS w
                       UNION ALL
                       UNWIND $src AS p RETURN $rid AS s, p[0] AS t, p[1] AS w }
                     WITH gds.graph.project($g, s, t,
                            {relationshipProperties: CASE WHEN t IS NULL THEN null ELSE {eth_eq: w} END}) AS g
                     RETURN g.nodeCount AS nodeCount, g.relationshipCount AS relationshipCount""",
                  g=GRAPH, rid=rid, src=[[int(i), float(b)] for i, b in zip(bias.node_id, bias.bias)]).single()
        print(f"gds projection: {p['nodeCount']:,} nodes, {p['relationshipCount']:,} rels "
              f"(parallel SENT summed; includes 1 virtual restart node and {len(bias)} restart edges)")
        rows = s.run("""CALL gds.pageRank.stream($g, {sourceNodes: [$rid], relationshipWeightProperty: 'eth_eq',
                          dampingFactor: $a, maxIterations: $it, tolerance: $tol})
                        YIELD nodeId, score RETURN nodeId, score""",
                     g=GRAPH, rid=rid, a=ALPHA, it=MAX_ITER, tol=TOL).data()
        s.run("CALL gds.graph.drop($g, false) YIELD graphName RETURN graphName", g=GRAPH).consume()
    r = pd.DataFrame(rows)
    r = r[r.nodeId != rid]
    return pd.Series(r.score.values, index=r.nodeId.map(nodes.set_index("node_id").address).values)


def run_aura(nodes, bias) -> pd.Series:
    """Aura Graph Analytics serverless session attached to the AuraDB instance in .env (untested)."""
    from graphdatascience.session import AuraAPICredentials, DbmsConnectionInfo, GdsSessions, SessionMemory
    load_env()
    if not (os.environ.get("AURA_CLIENT_ID") and os.environ.get("AURA_CLIENT_SECRET")):
        raise SystemExit("mode aura needs AURA_CLIENT_ID and AURA_CLIENT_SECRET in .env")
    sessions = GdsSessions(api_credentials=AuraAPICredentials(
        client_id=os.environ["AURA_CLIENT_ID"], client_secret=os.environ["AURA_CLIENT_SECRET"],
        project_id=os.environ.get("AURA_PROJECT_ID") or None))
    gds = sessions.get_or_create(
        session_name="ftm-ppr", memory=SessionMemory.m_2GB, ttl=timedelta(minutes=30),
        db_connection=DbmsConnectionInfo(os.environ["NEO4J_URI"], os.environ.get("NEO4J_USER", "neo4j"),
                                         os.environ["NEO4J_PASSWORD"]))
    try:
        # graphdatascience 2.5 session API: project.cypher(...) and snake_case page_rank
        G, _ = gds.graph.project.cypher(GRAPH, """
            CALL () { MATCH (a:Wallet) OPTIONAL MATCH (a)-[r:SENT]->(b:Wallet)
                      RETURN a, b, sum(r.eth_eq) AS w }
            RETURN gds.graph.project.remote(a, b, {relationshipProperties: CASE WHEN b IS NULL THEN null
                                                    ELSE {eth_eq: w} END})""")
        # remote projections keep database node ids, so id(n) from Q_NODES addresses the source nodes
        # [nodeId, bias] pairs: per-node restart weights (not available in local GDS 2.13)
        res = gds.page_rank.stream(G, source_nodes=[(int(i), float(b)) for i, b in zip(bias.node_id, bias.bias)],
                                   relationship_weight_property="eth_eq", damping_factor=ALPHA,
                                   max_iterations=MAX_ITER, tolerance=TOL)
        idmap = nodes.set_index("node_id").address
        out = pd.Series(res.score.values, index=res.nodeId.map(idmap).values)
        G.drop()
    finally:
        gds.delete()
    return out


def run_networkx(drv, nodes, bias) -> pd.Series:
    with drv.session() as s:
        e = pd.DataFrame(s.run(Q_EDGES).data())
    G = nx.DiGraph()
    G.add_nodes_from(nodes.address)
    for r in e.itertuples(index=False):
        G.add_edge(r.src, r.dst, weight=max(r.w, 1e-9))
    pers = dict(zip(bias.address, bias.bias))
    return pd.Series(nx.pagerank(G, alpha=ALPHA, personalization=pers, weight="weight", max_iter=MAX_ITER, tol=TOL))


def write_back(drv, df: pd.DataFrame, method: str) -> None:
    rows = df[["address", "ppr", "risk"]].to_dict("records")
    with drv.session() as s:
        for i in range(0, len(rows), 5000):
            s.run(Q_WRITE, rows=rows[i:i + 5000], method=method).consume()


def top(df: pd.DataFrame, k: int, conduit: bool) -> list[str]:
    d = df[df.is_conduit] if conduit else df[~df.is_seed]
    return d.sort_values("ppr", ascending=False).address.head(k).tolist()


def compare(a: pd.DataFrame, b: pd.DataFrame, la: str, lb: str) -> dict:
    res = {}
    for conduit in (False, True):
        ta, tb = top(a, 20, conduit), top(b, 20, conduit)
        name = "conduit_top20" if conduit else "nonseed_top20"
        res[name] = len(set(ta) & set(tb))
        same_order = sum(x == y for x, y in zip(ta, tb))
        print(f"{la} vs {lb} {name}: overlap {res[name]}/20, same rank position {same_order}/20")
    m = a.set_index("address").ppr.to_frame("a").join(b.set_index("address").ppr.rename("b"))
    res["spearman_all"] = float(m.a.rank().corr(m.b.rank()))
    res["max_abs_ppr_diff"] = float((m.a - m.b).abs().max())
    print(f"{la} vs {lb}: Spearman over {len(m):,} nodes {res['spearman_all']:.6f}; "
          f"max |ppr diff| {res['max_abs_ppr_diff']:.2e}")
    return res


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["gds", "aura", "networkx", "compare"], default="compare")
    ap.add_argument("--top-k", type=int, default=1000)
    a = ap.parse_args()

    with driver() as drv:
        with drv.session() as s:
            nodes = pd.DataFrame(s.run(Q_NODES).data())
        bias = restart_bias(nodes)
        print(f"graph: {len(nodes):,} wallets, {len(bias)} seeds with restart bias "
              f"(sum {bias.bias.sum():,.1f}; top seed share {bias.bias.max() / bias.bias.sum():.1%})")
        results = {}
        modes = ["gds", "networkx"] if a.mode == "compare" else [a.mode]
        for m in modes:
            t0 = time.time()
            score = {"gds": lambda: run_gds(drv, nodes, bias), "aura": lambda: run_aura(nodes, bias),
                     "networkx": lambda: run_networkx(drv, nodes, bias)}[m]()
            results[m] = finish(nodes, score)
            print(f"{m}: PageRank in {time.time() - t0:.2f} s")
        method = modes[0]
        final = results[method]
        t0 = time.time()
        write_back(drv, final, method)
        print(f"wrote ppr, risk to {len(final):,} Wallet nodes ({method}) in {time.time() - t0:.2f} s")

    if a.mode == "compare":
        compare(results["gds"], results["networkx"], "gds", "networkx")
        wl = pd.read_parquet(PQ / "watchlist.parquet")  # the original score_graph.py output
        old = final[["address", "is_seed", "is_conduit"]].merge(wl[["address", "ppr"]], on="address")
        compare(final, old, "gds", "score_graph.py")

    OUT.parent.mkdir(parents=True, exist_ok=True)
    out = final.sort_values("ppr", ascending=False).head(a.top_k).copy()
    out["rank"] = range(1, len(out) + 1)
    out["method"] = method
    out = out[["rank", "address", "ppr", "risk", "is_seed", "is_conduit", "is_contract", "hop_min",
               "out_degree", "eth_eq_out", "method"]]
    out.to_parquet(OUT, index=False)
    print(f"wrote {len(out):,} rows to {OUT.relative_to(ROOT)}")
    pd.set_option("display.width", 200)
    print(out[out.is_conduit].head(20).to_string(index=False))


if __name__ == "__main__":
    main()
