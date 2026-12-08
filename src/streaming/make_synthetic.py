"""Generate a tiny synthetic edges Parquet + watchlist Parquet for local testing.

Outputs (default): data/stream/synthetic/edges.parquet, watchlist.parquet

    python src/streaming/make_synthetic.py --rows 5000 --seed 7

Shape: a 2-hour window of random transfers between ~2,000 wallets. A small
watchlist (seed wallets at hop 0, neighbours at hop 1/2) is drawn from those
wallets and a "drain" burst from one hop-0 wallet is injected so the stream
produces a predictable cluster of alerts.
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import secrets
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
OUT_DIR = ROOT / "data" / "stream" / "synthetic"

USDT = "0xdac17f958d2ee523a2206206994597c13d831ec7"
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
CATEGORIES = ["hack", "sanctioned", "mixer", "phishing"]
SOURCES = ["ofac_sdn", "etherscan_label", "community_list"]


def rand_addr(rng: np.random.Generator) -> str:
    return "0x" + rng.bytes(20).hex()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rows", type=int, default=5000)
    ap.add_argument("--wallets", type=int, default=2000)
    ap.add_argument("--watchlist", type=int, default=60)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--start", default="2025-02-21T14:00:00", help="UTC start of the window")
    ap.add_argument("--hours", type=float, default=2.0)
    ap.add_argument("--out", default=str(OUT_DIR))
    args = ap.parse_args()

    rng = np.random.default_rng(args.seed)
    wallets = [rand_addr(rng) for _ in range(args.wallets)]
    start = pd.Timestamp(args.start)
    span_s = args.hours * 3600

    n = args.rows
    secs = np.sort(rng.uniform(0, span_s, n))
    ts = start + pd.to_timedelta(secs, unit="s")
    block_number = 21_895_000 + (secs // 12).astype(np.int64)
    # Zipf-ish popularity so a few wallets are hubs
    pop = 1.0 / np.arange(1, args.wallets + 1) ** 0.8
    pop /= pop.sum()
    frm = rng.choice(args.wallets, n, p=pop)
    to = rng.choice(args.wallets, n, p=pop)
    asset_pick = rng.choice(3, n, p=[0.6, 0.25, 0.15])
    assets = np.array(["ETH", USDT, USDC])[asset_pick]
    symbols = np.array(["ETH", "USDT", "USDC"])[asset_pick]
    amount = np.where(asset_pick == 0, rng.lognormal(-1.0, 1.5, n), rng.lognormal(6.0, 1.8, n))
    source = np.where(asset_pick == 0, "traces", "token_transfers")

    edges = pd.DataFrame({
        "tx_hash": ["0x" + secrets.token_hex(32) for _ in range(n)],
        "block_timestamp": ts,
        "block_number": block_number,
        "from_address": [wallets[i] for i in frm],
        "to_address": [wallets[i] for i in to],
        "asset": assets,
        "asset_symbol": symbols,
        "amount": amount.round(6),
        "source_table": source,
    })

    # Watchlist: sample from mid-popularity wallets (skip top hubs)
    wl_idx = rng.choice(np.arange(20, args.wallets), args.watchlist, replace=False)
    hop = rng.choice([0, 1, 2], args.watchlist, p=[0.2, 0.4, 0.4])
    base = np.select([hop == 0, hop == 1], [0.95, 0.6], 0.3)
    watch = pd.DataFrame({
        "address": [wallets[i] for i in wl_idx],
        "risk_score": np.clip(base + rng.normal(0, 0.05, args.watchlist), 0, 1).round(4).astype("float64"),
        "hop": hop.astype("int32"),
        "seed_category": rng.choice(CATEGORIES, args.watchlist),
        "seed_source": rng.choice(SOURCES, args.watchlist),
    })

    # Inject a drain burst: one hop-0 wallet fans out 40 ETH transfers in ~10 min
    seed_addr = watch.loc[watch.hop == 0, "address"].iloc[0] if (watch.hop == 0).any() else watch.address.iloc[0]
    k = 40
    bsecs = np.sort(rng.uniform(span_s * 0.5, span_s * 0.5 + 600, k))
    burst = pd.DataFrame({
        "tx_hash": ["0x" + secrets.token_hex(32) for _ in range(k)],
        "block_timestamp": start + pd.to_timedelta(bsecs, unit="s"),
        "block_number": 21_895_000 + (bsecs // 12).astype(np.int64),
        "from_address": seed_addr,
        "to_address": [rand_addr(rng) for _ in range(k)],
        "asset": "ETH",
        "asset_symbol": "ETH",
        "amount": rng.uniform(200, 1000, k).round(4),
        "source_table": "traces",
    })
    edges = pd.concat([edges, burst]).sort_values("block_timestamp").reset_index(drop=True)
    edges["block_timestamp"] = edges["block_timestamp"].astype("datetime64[us]").dt.tz_localize("UTC")
    edges["block_number"] = edges["block_number"].astype("int64")

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    edges.to_parquet(out / "edges.parquet", index=False)
    watch.to_parquet(out / "watchlist.parquet", index=False)

    wl = set(watch.address)
    hits = (edges.from_address.isin(wl).astype(int) + edges.to_address.isin(wl).astype(int)).sum()
    print(f"edges: {len(edges):,} rows -> {out / 'edges.parquet'}")
    print(f"watchlist: {len(watch)} rows -> {out / 'watchlist.parquet'}")
    print(f"expected alerts (edge-side matches): {hits:,}  (drain seed {seed_addr})")


if __name__ == "__main__":
    main()
