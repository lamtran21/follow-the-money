"""Run every named block in a Cypher file and save each result to queries/results/<prefix>_<name>.csv.

Blocks start with a line `// name: <name>` and end with `;`. Parameters come from files:
  $exploiter  seeds.parquet row with source public_reporting_onchain_verified (findings F5)
  $thorchain  top row of data/eda/hop2_top_contract_dest.csv (findings F18)
  $incident   --incident (default bybit)
Checks: shortest-path edges exist in the hop-edge Parquet; ask-it-twice blocks equal 7,161 / 2,372 / 4,789.
Writes queries/results/q5_summary.json with row counts, runtimes and check results.

Usage
  python src/graph/run_cypher_queries.py [--file queries/q5_pagerank_paths.cypher] [--edges PATH]
"""
from __future__ import annotations

import argparse
import json
import re
import time
from pathlib import Path

import pandas as pd

from load_neo4j import PQ, ROOT, driver

EXPECT = {"wallets_within_2_hops": 7161, "at_hop1": 2372, "at_hop2": 4789}  # F10


def blocks(text: str) -> list[tuple[str, str]]:
    out = []
    for part in re.split(r"^// name: ", text, flags=re.M)[1:]:
        name, body = part.split("\n", 1)
        body = "\n".join(l for l in body.splitlines() if not l.lstrip().startswith("//")).strip().rstrip(";")
        out.append((name.strip(), body))
    return out


def flat(v):
    return " > ".join(map(str, v)) if isinstance(v, list) else v


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--file", default=str(ROOT / "queries" / "q5_pagerank_paths.cypher"))
    ap.add_argument("--edges", default=str(PQ / "subgraph_edges.parquet"))
    ap.add_argument("--incident", default="bybit")
    ap.add_argument("--prefix", default="q5")
    a = ap.parse_args()

    seeds = pd.read_parquet(PQ / "seeds.parquet")
    params = {
        "exploiter": seeds.loc[seeds.source == "public_reporting_onchain_verified", "address"].iloc[0].lower(),
        "thorchain": pd.read_csv(ROOT / "data" / "eda" / "hop2_top_contract_dest.csv").to_address.iloc[0].lower(),
        "incident": a.incident,
    }
    res_dir = ROOT / "queries" / "results"
    res_dir.mkdir(parents=True, exist_ok=True)
    summary = {"file": Path(a.file).name, "params": params, "queries": {}, "checks": {}}
    results = {}
    with driver() as drv, drv.session() as s:
        for name, q in blocks(Path(a.file).read_text(encoding="utf-8")):
            t0 = time.time()
            rows = s.run(q, **{k: v for k, v in params.items() if f"${k}" in q}).data()
            dt = time.time() - t0
            df = pd.DataFrame(rows)
            results[name] = df
            df.map(flat).to_csv(res_dir / f"{a.prefix}_{name}.csv", index=False)
            summary["queries"][name] = {"rows": len(df), "runtime_s": round(dt, 3)}
            print(f"{name}: {len(df)} rows in {dt:.2f} s")
            if len(df) <= 3:
                print(df.to_string(index=False))

    edges = pd.read_parquet(a.edges, columns=["from_address", "to_address"])
    pairs = set(zip(edges.from_address.str.lower(), edges.to_address.str.lower()))
    sp = results.get("shortest_path_thorchain")
    if sp is not None and len(sp):
        path = sp.path_addresses.iloc[0]
        hops = list(zip(path[:-1], path[1:]))
        summary["checks"]["shortest_path_edges_in_parquet"] = f"{sum(h in pairs for h in hops)}/{len(hops)}"
    pe = results.get("path_exploiter_fbi_hop2_exit")
    if pe is not None and len(pe):
        ok = sum(all(h in pairs for h in [(r.exploiter, r.fbi_wallet), (r.fbi_wallet, r.hop1_wallet),
                                          (r.hop1_wallet, r.exit)]) for r in pe.itertuples())
        summary["checks"]["exit_path_edges_in_parquet"] = f"{ok}/{len(pe)} paths"
    for name in ("ask_twice_memo", "ask_twice_by_hop", "ask_twice_time_respecting", "ask_twice_hop_min"):
        if name in results and len(results[name]):
            row = results[name].iloc[0].to_dict()
            summary["checks"][name] = {k: {"got": int(v), "expected": EXPECT[k], "match": int(v) == EXPECT[k]}
                                       for k, v in row.items() if k in EXPECT}
    (res_dir / f"{a.prefix}_summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(json.dumps(summary["checks"], indent=2))


if __name__ == "__main__":
    main()
