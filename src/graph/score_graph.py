"""Risk propagation over the hop subgraph -> scored watchlist.

Stand-in for the Neo4j GDS step (Aura not provisioned yet): personalized PageRank in NetworkX.
  * nodes: every address in subgraph_edges
  * edges: aggregated (from -> to), weight = ETH-equivalent value moved
           (stablecoins converted at a FIXED assumed ETH_USD; real daily prices are a TODO)
  * restart (personalization) on seed wallets, weighted by label severity
  * risk_score in [0, 1]: seeds = 1.0; others = percentile rank of PPR mass among non-seeds

Outputs: data/parquet/watchlist.parquet (schema shared with src/streaming), data/eda/top_conduits.csv
"""
from pathlib import Path

import duckdb
import networkx as nx
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
PQ = ROOT / "data" / "parquet"
ETH_USD = 2500.0  # assumption; ETH traded roughly $2,000-2,800 in this window
SEVERITY = {"hack_proceeds": 1.0, "sanctions": 1.0, "scam": 0.5}
ETHLIKE = ("ETH", "WETH", "stETH", "wstETH", "mETH", "cmETH")

con = duckdb.connect()
con.execute("SET TimeZone = 'UTC'")
e = con.execute(f"""
  SELECT from_address, to_address,
         SUM(CASE WHEN asset_symbol IN {ETHLIKE} THEN amount ELSE amount / {ETH_USD} END) AS w,
         COUNT(*) AS n
  FROM read_parquet('{(PQ / 'subgraph_edges.parquet').as_posix()}') GROUP BY 1, 2""").df()
seeds = pd.read_parquet(PQ / "seeds.parquet")
cf = pd.read_parquet(PQ / "contract_flags.parquet").set_index("address")["is_contract"]
lvl = con.execute(f"""
  SELECT to_address AS address, MIN(hop) AS hop, ARRAY_AGG(DISTINCT bybit_lineage) AS lineages
  FROM read_parquet('{(PQ / 'subgraph_edges.parquet').as_posix()}') GROUP BY 1""").df()

G = nx.DiGraph()
for r in e.itertuples(index=False):
    G.add_edge(r.from_address, r.to_address, weight=max(r.w, 1e-9), n=r.n)
seed_cat = seeds.set_index("address")["category"]
seed_src = seeds.set_index("address")["source"]
# restart mass = severity x value the seed sent (value-weighted; equal weights let 2-ETH seeds
# outrank the 515k-ETH exploiter -- see findings F13)
seed_out = e.groupby("from_address").w.sum()
pers = {a: SEVERITY[seed_cat[a]] * max(seed_out.get(a, 0.0), 1e-3) for a in G.nodes if a in seed_cat.index}
print(f"graph: {G.number_of_nodes():,} nodes, {G.number_of_edges():,} edges, {len(pers)} seeds in graph")

ppr = nx.pagerank(G, alpha=0.85, personalization=pers, weight="weight", max_iter=200, tol=1e-10)

df = pd.DataFrame({"address": list(ppr), "ppr": list(ppr.values())})
df["is_seed"] = df.address.isin(seed_cat.index)
df["is_contract"] = df.address.map(cf).fillna(False).astype(bool)
df = df.merge(lvl[["address", "hop"]], on="address", how="left")
df.loc[df.is_seed, "hop"] = 0
df["hop"] = df["hop"].fillna(0).astype(int)
nonseed = ~df.is_seed
df.loc[nonseed, "risk_score"] = df.loc[nonseed, "ppr"].rank(pct=True)
df.loc[df.is_seed, "risk_score"] = 1.0

# lineage category for each node: nearest seed category reaching it (Bybit lineage -> hack_proceeds)
lin = con.execute(f"""
  WITH s AS (SELECT * FROM read_parquet('{(PQ / 'seeds.parquet').as_posix()}'))
  SELECT e.to_address AS address, ANY_VALUE(CASE WHEN e.bybit_lineage THEN 'hack_proceeds' END) AS bybit_cat,
         ANY_VALUE(s.category) AS hop1_cat, ANY_VALUE(s.source) AS hop1_src
  FROM read_parquet('{(PQ / 'subgraph_edges.parquet').as_posix()}') e
  LEFT JOIN s ON e.from_address = s.address GROUP BY 1""").df().set_index("address")
df["seed_category"] = df.address.map(seed_cat)
df["seed_category"] = df.seed_category.fillna(df.address.map(lin.bybit_cat)).fillna(df.address.map(lin.hop1_cat))
# hop-2 nodes outside the Bybit lineage inherit the category of the hop-1 wallet that paid them
parent_cat = (e.merge(df[["address", "seed_category"]], left_on="from_address", right_on="address")
              .dropna(subset=["seed_category"]).groupby("to_address").seed_category.first())
df["seed_category"] = df.seed_category.fillna(df.address.map(parent_cat)).fillna("unknown")
df["seed_source"] = df.address.map(seed_src).fillna(df.address.map(lin.hop1_src)).fillna(
    df.seed_category.map({"hack_proceeds": "bybit_lineage"})).fillna("derived")

# in/out ETH-eq for the conduit table
win = e.groupby("to_address").w.sum().rename("eth_eq_in")
wout = e.groupby("from_address").w.sum().rename("eth_eq_out")
df = df.join(win, on="address").join(wout, on="address")
df["out_degree"] = df.address.map(dict(G.out_degree()))

wl = df[["address", "risk_score", "hop", "seed_category", "seed_source", "is_contract", "ppr"]]
wl.to_parquet(PQ / "watchlist.parquet", index=False)

# conduit = passes funds on: non-seed, not a contract, out-degree > 0 (endpoints are exposure, not conduits)
top = (df[~df.is_seed & ~df.is_contract & (df.out_degree.fillna(0) > 0)].sort_values("ppr", ascending=False)
       .head(15)[["address", "hop", "ppr", "risk_score", "eth_eq_in", "eth_eq_out", "out_degree", "seed_category"]])
top.to_csv(ROOT / "data" / "eda" / "top_conduits.csv", index=False)
pd.set_option("display.width", 200)
print(top.to_string(index=False))

# concentration of propagated risk among non-seeds
ns = df[nonseed].sort_values("ppr", ascending=False)
tot = ns.ppr.sum()
for k in (10, 50, 100, 500):
    print(f"top {k:>4} non-seed wallets hold {ns.ppr.head(k).sum() / tot:.1%} of non-seed PPR mass")
print(f"watchlist rows: {len(wl):,}; risk>=0.9: {(wl.risk_score >= 0.9).sum():,}")
print(wl.seed_category.value_counts().to_string())
