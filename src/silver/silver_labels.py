"""Silver labels: one row per (address, source), effective-dated, with incident IDs.

usage: spark-submit silver_labels.py --base gs://ftm-aml-2ca76245

Inputs (uploaded to bronze/labels/ by infra/dataproc/upload_inputs.sh):
  seeds.csv            November seed list (FBI 51, OFAC 123, ScamSniffer 2,530, Bybit exploiter 1)
  labels_all.csv       W2's merged label table (2,950 rows: lists, incidents, 56 exits)
  incidents/*.csv      W2's incident seeds; only rows with verified_onchain = True are kept
Output fields (memo Section 4): address, source, category, incident_id, published_at, effective_from,
effective_to, source_url; plus role (exploiter / laundering / exit / list), verified_onchain and
nov_seed (row was in the November seeds.csv; the ask-it-twice run blocks exactly that set).
"""
from __future__ import annotations

import argparse
import sys

from pyspark.sql import functions as F, Window

sys.path.insert(0, ".")
from sparkjob import Metrics, spark  # noqa: E402

BYBIT = "bybit_2025_02_21"
BYBIT_EXPLOITER = "0x47666fab8bd0ac7003bce3f5c3585383f09486e2"
BYBIT_EXPLOIT_TS = "2025-02-21 14:16:11"   # F5, src/labels/verify_exploiter.sql


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    a = ap.parse_args()
    sp = spark("silver_labels")
    m = Metrics(sp, "silver_labels", a.base)
    rd = lambda p: sp.read.option("header", True).option("multiLine", True).option("escape", '"').csv(p)  # noqa: E731
    L = f"{a.base}/bronze/labels"

    la = rd(f"{L}/labels_all.csv").select(
        F.lower("address").alias("address"), "source", "category", "incident_id", "published_at",
        "effective_from", "effective_to", "source_url",
        F.lit(None).cast("string").alias("role"), F.lit(None).cast("boolean").alias("verified_onchain"),
        F.lit(False).alias("nov_seed"))
    inc = rd(f"{L}/incidents/").where(F.lower("verified_onchain") == "true").select(
        F.lower("address").alias("address"), F.concat(F.lit("incident_"), F.col("source")).alias("source"),
        "category", "incident_id", "published_at", F.lit(None).cast("string").alias("effective_from"),
        F.lit(None).cast("string").alias("effective_to"), "source_url", "role",
        F.lit(True).alias("verified_onchain"), F.lit(False).alias("nov_seed"))
    sd = rd(f"{L}/seeds.csv").select(
        F.lower("address").alias("address"), "source", "category",
        F.when(F.col("is_bybit_seed") == "True", F.lit(BYBIT)).alias("incident_id"),
        F.col("list_date").alias("published_at"), F.lit(None).cast("string").alias("effective_from"),
        F.lit(None).cast("string").alias("effective_to"), F.lit(None).cast("string").alias("source_url"),
        F.lit(None).cast("string").alias("role"), F.lit(None).cast("boolean").alias("verified_onchain"),
        F.lit(True).alias("nov_seed"))
    allr = la.unionByName(inc).unionByName(sd)
    m["input_rows"] = {"labels_all": la.count(), "incidents_verified": inc.count(), "seeds_csv": sd.count()}

    w = Window.partitionBy("address", "source")
    first = lambda c: F.first(c, ignorenulls=True).over(w)  # noqa: E731
    lab = (allr.select("address", "source", *[first(c).alias(c) for c in
                       ["category", "incident_id", "published_at", "effective_from", "effective_to",
                        "source_url", "role", "verified_onchain"]],
                       F.max(F.col("nov_seed").cast("int")).over(w).cast("boolean").alias("nov_seed"))
           .dropDuplicates(["address", "source"]))
    # incident rows from labels_all lack role; take it from the incident files by (address, incident_id)
    roles = inc.select("address", "incident_id", F.col("role").alias("inc_role")).dropDuplicates(["address", "incident_id"])
    lab = (lab.join(roles, ["address", "incident_id"], "left")
           .withColumn("role", F.coalesce(
               "role", "inc_role",
               F.when(F.col("address") == BYBIT_EXPLOITER, F.lit("exploiter")),
               F.when(F.col("source").startswith("fbi_"), F.lit("laundering")),
               F.when(F.col("source").startswith("exits_"), F.lit("exit")),
               F.lit("list")))
           .withColumn("effective_from", F.coalesce(
               F.when(F.col("address") == BYBIT_EXPLOITER, F.lit(BYBIT_EXPLOIT_TS)),
               "effective_from", "published_at"))
           .withColumn("effective_from", F.to_timestamp("effective_from"))
           .withColumn("effective_to", F.to_timestamp("effective_to"))
           .withColumn("published_at", F.to_timestamp("published_at"))
           .drop("inc_role"))
    lab.coalesce(1).write.mode("overwrite").parquet(f"{a.base}/silver/labels")
    s = sp.read.parquet(f"{a.base}/silver/labels")
    m["rows"] = s.count()
    m["distinct_addresses"] = s.select("address").distinct().count()
    m["nov_seed_addresses"] = s.where("nov_seed").select("address").distinct().count()
    m["by_incident_role"] = {f"{r.incident_id}/{r.role}": r.n for r in
                             s.where("incident_id is not null").groupBy("incident_id", "role")
                             .agg(F.countDistinct("address").alias("n")).collect()}
    m.write()


if __name__ == "__main__":
    main()
