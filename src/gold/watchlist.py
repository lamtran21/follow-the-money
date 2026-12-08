"""Gold watchlist: one row per wallet for the streaming join (memo Section 4, gold/watchlist).

usage: spark-submit watchlist.py --base gs://ftm-aml-2ca76245 [--run prod] [--version w1_2026-12-08]

Rows:
  - every non-exit labelled address (FBI, OFAC, ScamSniffer, incident seeds): risk_score 1.0, hop 0
  - every non-seed wallet in gold/wallet_features/run=<run> that is an EOA (contracts and hubs are terminal
    and stay off the list): risk_score = max over incidents
Fields: address, risk_score, hop, category, incident_id, watchlist_version, plus the streaming contract
columns seed_category and seed_source (src/streaming/edge_schema.py WATCHLIST_COLUMNS).
"""
from __future__ import annotations

import argparse
import datetime as dt
import sys

from pyspark.sql import functions as F, Window

sys.path.insert(0, ".")
from sparkjob import Metrics, spark  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    ap.add_argument("--run", default="prod")
    ap.add_argument("--version", default=f"w1_{dt.date.today().isoformat()}")
    a = ap.parse_args()
    sp = spark("watchlist")
    m = Metrics(sp, "watchlist", a.base, a.run)
    lab = sp.read.parquet(f"{a.base}/silver/labels").where("role != 'exit'")
    wf = sp.read.parquet(f"{a.base}/gold/wallet_features/run={a.run}")
    m["input_rows"] = {"labels": lab.count(), "wallet_features": wf.count()}

    listed = lab.select("address", F.lit(1.0).alias("risk_score"), F.lit(0).alias("hop"),
                        F.col("category"), "incident_id", F.col("category").alias("seed_category"),
                        F.col("source").alias("seed_source"), F.lit(0).alias("prio"))
    down = (wf.where("not is_seed and not is_contract and not is_hub")
            .select("address", "risk_score", F.col("hop_min").alias("hop"), F.lit("downstream").alias("category"),
                    "incident_id", F.lit("hack_proceeds").alias("seed_category"),
                    F.concat(F.lit("gold_hops:"), F.col("incident_id")).alias("seed_source"), F.lit(1).alias("prio")))
    w = Window.partitionBy("address").orderBy("prio", F.desc("risk_score"), "hop")
    wl = (listed.unionByName(down).withColumn("r", F.row_number().over(w)).where("r = 1")
          .drop("r", "prio").withColumn("watchlist_version", F.lit(a.version)))
    wl.coalesce(1).write.mode("overwrite").parquet(f"{a.base}/gold/watchlist")
    g = sp.read.parquet(f"{a.base}/gold/watchlist")
    m["rows"] = g.count()
    m["risk_ge_0_9"] = g.where("risk_score >= 0.9").count()
    m["by_category"] = {r.category: r.n for r in g.groupBy("category").agg(F.count("*").alias("n")).collect()}
    m.write()


if __name__ == "__main__":
    main()
