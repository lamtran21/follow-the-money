"""Silver transfers: bronze value edges -> one clean row per value transfer.

usage: spark-submit silver_transfers.py --base gs://ftm-aml-2ca76245 [--months 2025-01,2025-02]

Steps (memo Section 2 Layers, Section 4 data model):
 1. edge_id = tx_hash + ':' + (trace_address or 'log' + log_index); dedupe on edge_id.
 2. amount = raw value / 10^decimals (ETH 18; token decimals from the whitelist).
 3. Fixed ETH ratios for wstETH, mETH and cmETH, measured from mint transactions in bronze
    (median over Q1 2025 of underlying sent / wrapper minted in the same tx). Written to
    silver/asset_ratios. ETH, WETH, stETH count 1:1.
 4. eth_eq and usd from silver/prices_daily (ETH close per day, stablecoins 1.0, W2's
    data/labels/prices_daily.csv uploaded to bronze/prices/).
 5. is_dust = eth_eq < 1e-9. Dust rows stay in silver with the flag; gold jobs drop them.
    (The November BigQuery edge set kept dust, so the ask-it-twice run can reproduce it.)
 6. Write silver/transfers partitioned by block_date.
"""
from __future__ import annotations

import argparse
import sys

from pyspark.sql import functions as F

sys.path.insert(0, ".")
from sparkjob import ZERO, Metrics, spark  # noqa: E402

TOKENS = [  # address, symbol, decimals, kind
    ("ETH", "ETH", 18, "eth"),
    ("0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", "WETH", 18, "eth"),
    ("0xae7ab96520de3a18e5e111b5eaab095312d7fe84", "stETH", 18, "eth"),
    ("0x7f39c581f595b53c5cb19bd0b3f8da6c935e2ca0", "wstETH", 18, "ratio"),
    ("0xd5f7838f5c461feff7fe49ea5ebaf7728bb0adfa", "mETH", 18, "ratio"),
    ("0xe6829d9a7ee3040e1276fa75293bde931859e8fa", "cmETH", 18, "ratio"),
    ("0xdac17f958d2ee523a2206206994597c13d831ec7", "USDT", 6, "usd"),
    ("0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", "USDC", 6, "usd"),
    ("0x6b175474e89094c44da98b954eedeac495271d0f", "DAI", 18, "usd"),
]
# wrapper -> underlying whose same-tx outflow from the mint recipient prices the wrapper
RATIO_UNDERLYING = {"wstETH": "stETH", "mETH": "ETH", "cmETH": "mETH"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    ap.add_argument("--months", default="")
    a = ap.parse_args()
    sp = spark("silver_transfers")
    m = Metrics(sp, "silver_transfers", a.base, a.months.replace(",", "_"))

    br = sp.read.parquet(f"{a.base}/bronze/eth_value_edges/")
    if a.months:
        br = br.where(F.col("month").isin(a.months.split(",")))
    m["bronze_rows"] = br.count()

    tok = sp.createDataFrame(TOKENS, "asset string, symbol string, dec int, kind string")
    e = (br.withColumn("edge_id", F.when(F.col("source_table") == "traces",
                                         F.concat_ws(":", "tx_hash", F.coalesce("trace_address", F.lit(""))))
                       .otherwise(F.concat(F.col("tx_hash"), F.lit(":log"), F.col("log_index").cast("string"))))
         .join(F.broadcast(tok), "asset")
         .withColumn("amount", F.col("value_raw").cast("double") / F.pow(F.lit(10.0), F.col("dec")))
         .withColumn("block_date", F.to_date("block_timestamp")))

    # 1. dedupe on edge_id. Check first with a narrow shuffle of one 64-bit hash per row (~1 GB for 154M
    #    rows); run the full-width dropDuplicates only when duplicates exist. The first Dataproc run
    #    (2026-12-08) did a full-width dropDuplicates + persist: 33 GB shuffle and a 154M-row cache on
    #    pd-standard disks; the job had not finished after 2.4 h.
    n_hash = e.select(F.xxhash64("edge_id").alias("h")).distinct().count()
    m["distinct_edge_id_hashes"] = n_hash
    if n_hash < m.m["bronze_rows"]:
        e = e.dropDuplicates(["edge_id"])
        m["dedupe"] = "dropDuplicates applied"
    else:
        m["dedupe"] = "no duplicate edge_id; dropDuplicates skipped"

    # 3. wrapper ratios from mints: wrapper minted (from 0x0) to R, underlying sent by R, same tx.
    #    Only rows in mint transactions are read twice (broadcast semi-join on the mint tx hashes).
    mints = (e.where((F.col("from_address") == ZERO) & F.col("symbol").isin(list(RATIO_UNDERLYING)))
             .groupBy("tx_hash", "to_address", "symbol").agg(F.sum("amount").alias("minted"), F.count("*").alias("n"))
             .where("n = 1")).persist()
    m["wrapper_mint_rows"] = mints.count()
    und_map = sp.createDataFrame(list(RATIO_UNDERLYING.items()), "symbol string, und string")
    und = (e.where(F.col("symbol").isin(list(set(RATIO_UNDERLYING.values()))))
           .join(F.broadcast(mints.select(F.col("tx_hash").alias("u_tx")).distinct()), F.col("tx_hash") == F.col("u_tx"))
           .groupBy("u_tx", F.col("from_address").alias("u_from"), F.col("symbol").alias("u_sym"))
           .agg(F.sum("amount").alias("sent"), F.count("*").alias("nu")))
    r = (mints.join(F.broadcast(und_map), "symbol")
         .join(und.where("nu = 1"), (F.col("tx_hash") == F.col("u_tx")) & (F.col("to_address") == F.col("u_from"))
               & (F.col("und") == F.col("u_sym")))
         .select("symbol", "und", (F.col("sent") / F.col("minted")).alias("ratio"))
         .where("ratio between 0.5 and 2.0")
         .groupBy("symbol", "und").agg(F.percentile_approx("ratio", 0.5, 10000).alias("ratio_to_und"),
                                       F.count("*").alias("n_mint_txs"))).collect()
    ratio_und = {x.symbol: (x.ratio_to_und, x.und, x.n_mint_txs) for x in r}

    def to_eth(sym, depth=0):
        if sym in ("ETH", "WETH", "stETH"):
            return 1.0
        if sym not in ratio_und or depth > 3:
            return 1.0
        rr, u, _ = ratio_und[sym]
        return rr * to_eth(u, depth + 1)
    ratios = [(s, float(to_eth(s)), ratio_und.get(s, (None, None, 0))[2],
               ratio_und.get(s, (None, None, 0))[1], float(ratio_und[s][0]) if s in ratio_und else None)
              for s in RATIO_UNDERLYING]
    rdf = sp.createDataFrame(ratios, "symbol string, eth_per_token double, n_mint_txs long, underlying string, "
                                     "underlying_per_token double")
    rdf.withColumn("months", F.lit(a.months or "all")).coalesce(1).write.mode("overwrite").parquet(
        f"{a.base}/silver/asset_ratios/months={a.months or 'all'}")
    m["asset_ratios"] = {x[0]: {"eth_per_token": round(x[1], 5), "n_mint_txs": x[2]} for x in ratios}

    # 4. prices
    pr = (sp.read.option("header", True).csv(f"{a.base}/bronze/prices/prices_daily.csv")
          .select(F.to_date("date").alias("block_date"), "symbol", F.col("usd").cast("double").alias("usd")))
    pr.write.mode("overwrite").parquet(f"{a.base}/silver/prices_daily")
    eth_px = pr.where("symbol = 'ETH'").select("block_date", F.col("usd").alias("eth_usd"))
    ratio_col = F.create_map(*[x for s, v, *_ in ratios for x in (F.lit(s), F.lit(v))])

    e = e.join(F.broadcast(eth_px), "block_date", "left")
    eth_eq = (F.when(F.col("kind") == "eth", F.col("amount"))
              .when(F.col("kind") == "ratio", F.col("amount") * ratio_col[F.col("symbol")])
              .otherwise(F.col("amount") / F.col("eth_usd")))
    usd = F.when(F.col("kind") == "usd", F.col("amount")).otherwise(eth_eq * F.col("eth_usd"))
    out = e.select(
        "edge_id", "tx_hash", F.col("block_timestamp").alias("ts"), "block_number",
        F.col("from_address").alias("from"), F.col("to_address").alias("to"), "asset", "symbol", "amount",
        eth_eq.alias("eth_eq"), usd.alias("usd"), "source_table", "trace_type",
        (eth_eq < 1e-9).alias("is_dust"), "block_date")
    # no repartition: a full-width shuffle of 154M rows costs more than the extra small files
    (out.write.mode("overwrite").partitionBy("block_date")
     .parquet(f"{a.base}/silver/transfers"))
    s = sp.read.parquet(f"{a.base}/silver/transfers")
    if a.months:
        s = s.where(F.date_format("block_date", "yyyy-MM").isin(a.months.split(",")))
    agg = s.agg(F.count("*").alias("n"), F.sum(F.col("is_dust").cast("int")).alias("dust"),
                F.sum("eth_eq").alias("eth_eq"), F.countDistinct("block_date").alias("days"),
                F.sum(F.col("eth_eq").isNull().cast("int")).alias("no_price")).first()
    m["missing_eth_eq_rows"] = agg.no_price
    m["silver_rows"] = agg.n
    m["dust_rows"] = agg.dust
    m["days"] = agg.days
    m["by_symbol"] = {r.symbol: r.n for r in s.groupBy("symbol").agg(F.count("*").alias("n")).collect()}
    m.write()


if __name__ == "__main__":
    main()
