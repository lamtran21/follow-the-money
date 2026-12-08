"""Silver addresses: one row per address seen in silver/transfers (non-dust rows).

usage: spark-submit silver_addresses.py --base gs://ftm-aml-2ca76245

Fields (memo Section 4): address, is_contract, out_deg, in_deg, n_receivers, first_seen, last_seen,
eth_eq_in, eth_eq_out; plus n_senders, contract_created_ts, is_erc20.
out_deg / in_deg count transfers; n_receivers / n_senders count distinct counterparties.
is_contract = address appears in crypto_ethereum.contracts (bronze/contracts, all history), the same
rule as the November contract_flags.sql.
This is the full shuffle over every address in the 90-day window.
"""
from __future__ import annotations

import argparse
import sys

from pyspark.sql import functions as F

sys.path.insert(0, ".")
from sparkjob import Metrics, spark  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    a = ap.parse_args()
    sp = spark("silver_addresses")
    m = Metrics(sp, "silver_addresses", a.base)
    t = sp.read.parquet(f"{a.base}/silver/transfers").where("not is_dust")
    m["input_rows"] = t.count()

    out = t.groupBy(F.col("from").alias("address")).agg(
        F.count("*").alias("out_deg"), F.countDistinct("to").alias("n_receivers"),
        F.sum("eth_eq").alias("eth_eq_out"), F.min("ts").alias("first_out"), F.max("ts").alias("last_out"))
    inn = t.groupBy(F.col("to").alias("address")).agg(
        F.count("*").alias("in_deg"), F.countDistinct("from").alias("n_senders"),
        F.sum("eth_eq").alias("eth_eq_in"), F.min("ts").alias("first_in"), F.max("ts").alias("last_in"))
    c = (sp.read.parquet(f"{a.base}/bronze/contracts/")
         .select("address", F.col("created_ts").alias("contract_created_ts"), "is_erc20"))
    addr = (out.join(inn, "address", "full").join(c, "address", "left")
            .select("address", F.col("contract_created_ts").isNotNull().alias("is_contract"),
                    F.coalesce("out_deg", F.lit(0)).alias("out_deg"),
                    F.coalesce("in_deg", F.lit(0)).alias("in_deg"),
                    F.coalesce("n_receivers", F.lit(0)).alias("n_receivers"),
                    F.coalesce("n_senders", F.lit(0)).alias("n_senders"),
                    F.least("first_out", "first_in").alias("first_seen"),
                    F.greatest("last_out", "last_in").alias("last_seen"),
                    F.coalesce("eth_eq_in", F.lit(0.0)).alias("eth_eq_in"),
                    F.coalesce("eth_eq_out", F.lit(0.0)).alias("eth_eq_out"),
                    "contract_created_ts", F.coalesce("is_erc20", F.lit(False)).alias("is_erc20")))
    addr.write.mode("overwrite").parquet(f"{a.base}/silver/addresses")
    s = sp.read.parquet(f"{a.base}/silver/addresses")
    r = s.agg(F.count("*").alias("n"), F.sum(F.col("is_contract").cast("int")).alias("contracts"),
              F.sum((F.col("n_receivers") > 500).cast("int")).alias("hubs500"),
              F.sum((F.col("out_deg") == 1).cast("int")).alias("outdeg1"),
              F.sum((F.col("out_deg") > 0).cast("int")).alias("senders")).first()
    m["addresses"] = r.n
    m["contracts"] = r.contracts
    m["hubs_gt500_receivers"] = r.hubs500
    m["senders"] = r.senders
    m["senders_outdeg1"] = r.outdeg1
    m.write()


if __name__ == "__main__":
    main()
