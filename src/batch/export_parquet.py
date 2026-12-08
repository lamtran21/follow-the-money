"""Export the hop subgraph from BigQuery to local Parquet (data/parquet/).

Files:
  edges_raw.parquet      hop1_edges ∪ hop2_edges BEFORE contract pruning (for an independent recount)
  subgraph_edges.parquet pruned subgraph (what the graph + streaming layers use)
  contract_flags.parquet address -> is_contract
  seeds.parquet          seed labels
  hop1_hubs.parquet      hop-1 wallets not expanded (out-degree > 500)
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from common import gcp  # noqa: E402

OUT = ROOT / "data" / "parquet"
P = f"`{gcp.GCP_PROJECT}.aml"
QUERIES = {
    "edges_raw": f"""
        SELECT tx_hash, block_timestamp, block_number, from_address, to_address, asset, asset_symbol, amount,
               source_table, hop, is_bybit_seed AS bybit_lineage FROM {P}.hop1_edges`
        UNION ALL
        SELECT tx_hash, block_timestamp, block_number, from_address, to_address, asset, asset_symbol, amount,
               source_table, hop, from_bybit FROM {P}.hop2_edges`""",
    "subgraph_edges": f"SELECT * FROM {P}.subgraph_edges`",
    "contract_flags": f"SELECT * FROM {P}.contract_flags`",
    "seeds": f"SELECT * FROM {P}.seeds`",
    "hop1_hubs": f"SELECT * FROM {P}.hop1_hubs`",
}

if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for name, q in QUERIES.items():
        df = gcp.run(q, max_gb=1, label=f"export_{name}")
        df.to_parquet(OUT / f"{name}.parquet", index=False)
        print(f"  wrote {name}.parquet  rows={len(df):,}")
