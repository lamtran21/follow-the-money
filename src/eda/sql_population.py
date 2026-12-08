"""Population EDA for the Bybit window (all Ethereum activity, not just the hop subgraph).

Writes CSVs to data/eda/. Each query is dry-run and byte-capped.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from common import gcp  # noqa: E402

W = "block_timestamp >= '2025-02-21' AND block_timestamp < '2025-03-11'"
TX = "`bigquery-public-data.crypto_ethereum.transactions`"
TT = "`bigquery-public-data.crypto_ethereum.token_transfers`"
WL = ("'0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2','0xdac17f958d2ee523a2206206994597c13d831ec7',"
      "'0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48','0x6b175474e89094c44da98b954eedeac495271d0f',"
      "'0xae7ab96520de3a18e5e111b5eaab095312d7fe84','0x7f39c581f595b53c5cb19bd0b3f8da6c935e2ca0',"
      "'0xd5f7838f5c461feff7fe49ea5ebaf7728bb0adfa','0xe6829d9a7ee3040e1276fa75293bde931859e8fa'")

Q = {
    "daily_tx": f"""
      SELECT DATE(block_timestamp) d, COUNT(*) n_tx,
             COUNTIF(receipt_status = 0) n_failed, COUNTIF(value = 0) n_zero_value,
             COUNT(DISTINCT from_address) senders, SUM(value)/1e18 eth_moved,
             APPROX_QUANTILES(receipt_effective_gas_price, 2)[OFFSET(1)]/1e9 median_gas_gwei
      FROM {TX} WHERE {W} GROUP BY d ORDER BY d""",
    "value_hist": f"""
      SELECT CAST(FLOOR(LOG10(CAST(value AS FLOAT64)/1e18)) AS INT64) log10_eth, COUNT(*) n
      FROM {TX} WHERE {W} AND value > 0 AND receipt_status = 1 GROUP BY 1 ORDER BY 1""",
    "degree_hist": f"""
      WITH o AS (SELECT from_address a, COUNT(DISTINCT to_address) k FROM {TX} WHERE {W} GROUP BY 1),
           i AS (SELECT to_address a, COUNT(DISTINCT from_address) k FROM {TX} WHERE {W} AND to_address IS NOT NULL GROUP BY 1)
      SELECT 'out' dir, k, COUNT(*) n FROM o GROUP BY k
      UNION ALL SELECT 'in', k, COUNT(*) FROM i GROUP BY k""",
    "top_in_degree": f"""
      SELECT to_address, COUNT(DISTINCT from_address) in_deg, COUNT(*) n_tx
      FROM {TX} WHERE {W} AND to_address IS NOT NULL GROUP BY 1 ORDER BY in_deg DESC LIMIT 25""",
    "token_mix": f"""
      SELECT token_address IN ({WL}) AS whitelisted, COUNT(*) n, COUNT(DISTINCT token_address) n_tokens
      FROM {TT} WHERE {W} GROUP BY 1""",
}

if __name__ == "__main__":
    out = ROOT / "data" / "eda"
    out.mkdir(parents=True, exist_ok=True)
    for name, q in Q.items():
        df = gcp.run(q, max_gb=8, label=f"eda_{name}")
        df.to_csv(out / f"{name}.csv", index=False)
        print(df.head(30).to_string(index=False) if len(df) < 40 else df.head(10).to_string(index=False))
