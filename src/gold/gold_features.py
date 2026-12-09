"""Gold wallet features: one row per (address, incident_id) reached by a gold_hops run.

usage: spark-submit gold_features.py --base gs://ftm-aml-2ca76245 --run prod [--population q4.sql]

Features (memo Section 4, gold/wallet_features):
  hop_min, first_tainted_ts       from gold/hop_nodes
  taint_eth_eq                    sum of eth_eq on kept hop edges into the wallet
  eth_eq_in, eth_eq_out           all non-dust silver flows of the wallet with ts >= first_tainted_ts
                                  (to the run's window end)
  first_out_ts, dwell_min         first outflow at or after first_tainted_ts; minutes in between
  out_in                          eth_eq_out / eth_eq_in
  pass_through                    dwell_min <= 30 and 0.95 <= out_in <= 1.05 and eth_eq_in >= 1
                                  (the Q4 signature; F16 measured it on Bybit hop 1)
  taint_frac                      min(1, taint_eth_eq / eth_eq_in)
  ppr                             NULL here; W3 writes personalized PageRank from Neo4j
  risk_score                      seeds 1.0; others taint_frac x hop weight (1.0, 0.8, 0.6 for hops 1-3)
                                  x behaviour (1.0 pass-through EOA, 0.7 other EOA, 0.5 contract or hub)
  is_listed                       address has any row in silver/labels
With --population: runs the Q4 Spark SQL over all of silver and writes gold/population_passthrough.
"""
from __future__ import annotations

import argparse
import sys

from pyspark.sql import functions as F

sys.path.insert(0, ".")
from sparkjob import Metrics, spark  # noqa: E402

WINDOW_END = {"ask_twice": "2025-03-11 00:00:00"}
DEFAULT_END = "2025-04-01 00:00:00"


def register_views(sp, base, run):
    sp.read.parquet(f"{base}/silver/transfers").createOrReplaceTempView("silver_transfers")
    sp.read.parquet(f"{base}/silver/addresses").createOrReplaceTempView("silver_addresses")
    sp.read.parquet(f"{base}/silver/labels").createOrReplaceTempView("silver_labels")
    sp.read.parquet(f"{base}/gold/hop_nodes/run={run}").createOrReplaceTempView("gold_hop_nodes")
    sp.read.parquet(f"{base}/gold/hop_edges/run={run}").createOrReplaceTempView("gold_hop_edges")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    ap.add_argument("--run", default="prod")
    ap.add_argument("--population", default="", help="path to queries/q4_passthrough_base_rate.sql")
    a = ap.parse_args()
    sp = spark(f"gold_features_{a.run}")
    m = Metrics(sp, "gold_features", a.base, a.run)
    end = WINDOW_END.get(a.run.split("_jan")[0], DEFAULT_END)
    register_views(sp, a.base, a.run)

    nodes = sp.table("gold_hop_nodes")
    he = sp.table("gold_hop_edges")
    t = sp.table("silver_transfers").where(f"not is_dust and ts < timestamp'{end}' and block_date <= date'{end[:10]}'")
    m["input_rows"] = {"nodes": nodes.count(), "hop_edges": he.count()}

    taint = he.groupBy(F.col("to").alias("address"), "incident_id").agg(F.sum("eth_eq").alias("taint_eth_eq"))
    nb = F.broadcast(nodes.select("address", "incident_id", "first_tainted_ts"))
    out = (t.join(nb, t["from"] == F.col("address")).where(F.col("ts") >= F.col("first_tainted_ts"))
           .groupBy("address", "incident_id").agg(F.sum("eth_eq").alias("eth_eq_out"), F.min("ts").alias("first_out_ts"),
                                                  F.countDistinct("to").alias("n_receivers_after")))
    inn = (t.join(nb, t["to"] == F.col("address")).where(F.col("ts") >= F.col("first_tainted_ts"))
           .groupBy("address", "incident_id").agg(F.sum("eth_eq").alias("eth_eq_in")))
    labelled = sp.table("silver_labels").select("address").distinct().withColumn("is_listed", F.lit(True))

    f = (nodes.join(taint, ["address", "incident_id"], "left").join(out, ["address", "incident_id"], "left")
         .join(inn, ["address", "incident_id"], "left").join(F.broadcast(labelled), "address", "left")
         .withColumn("taint_eth_eq", F.coalesce("taint_eth_eq", F.lit(0.0)))
         .withColumn("eth_eq_in", F.coalesce("eth_eq_in", F.lit(0.0)))
         .withColumn("eth_eq_out", F.coalesce("eth_eq_out", F.lit(0.0)))
         .withColumn("is_listed", F.coalesce("is_listed", F.lit(False)))
         .withColumn("dwell_min", (F.unix_timestamp("first_out_ts") - F.unix_timestamp("first_tainted_ts")) / 60.0)
         .withColumn("out_in", F.when(F.col("eth_eq_in") > 0, F.col("eth_eq_out") / F.col("eth_eq_in")))
         .withColumn("pass_through", F.coalesce((F.col("dwell_min") <= 30) & F.col("out_in").between(0.95, 1.05)
                                                & (F.col("eth_eq_in") >= 1), F.lit(False)))
         .withColumn("taint_frac", F.when(F.col("eth_eq_in") > 0,
                                          F.least(F.lit(1.0), F.col("taint_eth_eq") / F.col("eth_eq_in"))).otherwise(0.0))
         .withColumn("hop_w", F.when(F.col("hop_min") == 1, 1.0).when(F.col("hop_min") == 2, 0.8).otherwise(0.6))
         .withColumn("beh", F.when(F.col("is_contract") | F.coalesce("is_hub", F.lit(False)), 0.5)
                     .when(F.col("pass_through"), 1.0).otherwise(0.7))
         .withColumn("risk_score", F.when(F.col("is_seed"), 1.0)
                     .otherwise(F.round(F.col("taint_frac") * F.col("hop_w") * F.col("beh"), 6)))
         .withColumn("ppr", F.lit(None).cast("double"))
         .select("address", "incident_id", "hop_min", "first_tainted_ts", "first_out_ts", "dwell_min", "out_in",
                 "taint_eth_eq", "eth_eq_in", "eth_eq_out", "n_receivers_after", "taint_frac", "pass_through",
                 "is_contract", F.coalesce("is_hub", F.lit(False)).alias("is_hub"), "is_seed", "is_listed",
                 "ppr", "risk_score"))
    f.write.mode("overwrite").parquet(f"{a.base}/gold/wallet_features/run={a.run}")
    g = sp.read.parquet(f"{a.base}/gold/wallet_features/run={a.run}")
    m["rows"] = g.count()
    s = (g.where("not is_seed and not is_contract").groupBy("incident_id", "hop_min")
         .agg(F.count("*").alias("n"), F.expr("percentile_approx(dwell_min, 0.5)").alias("med_dwell_min"),
              F.avg(F.col("out_in").between(0.95, 1.05).cast("int")).alias("share_outin_95_105"),
              F.avg(F.col("pass_through").cast("int")).alias("share_pass_through"),
              F.sum((F.col("risk_score") >= 0.9).cast("int")).alias("risk_ge_0_9")).collect())
    m["eoa_summary"] = [r.asDict() for r in s]

    if a.population:
        sp.read.parquet(f"{a.base}/gold/hop_nodes/run=prod").createOrReplaceTempView("gold_hop_nodes")
        sql = open(a.population).read()
        sql = "\n".join(l for l in sql.splitlines() if not l.strip().startswith("--"))
        stmts = [x.strip() for x in sql.split(";") if x.strip()]
        for st in stmts[:-1]:
            sp.sql(st)
        sp.table("q4_wallets").write.mode("overwrite").parquet(f"{a.base}/gold/q4_wallets")
        sp.read.parquet(f"{a.base}/gold/q4_wallets").createOrReplaceTempView("q4_wallets")
        res = sp.sql(stmts[-1])
        res.coalesce(1).write.mode("overwrite").parquet(f"{a.base}/gold/population_passthrough")
        m["population"] = [r.asDict() for r in sp.read.parquet(f"{a.base}/gold/population_passthrough").collect()]
        # spot check: 10 random pass-through wallets recomputed from raw silver rows (DataFrame API)
        smp = [{k: (float(v) if k in ("dwell_min", "out_in", "eth_in", "eth_out") and v is not None else v) for k, v in r.asDict().items()} for r in sp.table("q4_wallets").where("pass_through").orderBy(F.rand(42)).limit(10).collect()]
        addrs = [r["address"] for r in smp]
        raw = sp.table("silver_transfers").where("not is_dust").where(F.col("from").isin(addrs) | F.col("to").isin(addrs)).collect()
        checks = []
        for r in smp:
            ins = [x for x in raw if x["to"] == r["address"]]
            fi = min(x["ts"] for x in ins)
            ein = sum(x["eth_eq"] for x in ins)
            outs = [x for x in raw if x["from"] == r["address"] and x["ts"] >= fi]
            fo = min(x["ts"] for x in outs) if outs else None
            eout = sum(x["eth_eq"] for x in outs)
            dw = (fo - fi).total_seconds() / 60 if fo else None
            checks.append({"address": r["address"], "sql_dwell_min": round(r["dwell_min"], 3),
                           "raw_dwell_min": round(dw, 3) if dw is not None else None,
                           "sql_out_in": round(r["out_in"], 5), "raw_out_in": round(eout / ein, 5),
                           "n_raw_rows": len(ins) + len(outs),
                           "agree": dw is not None and abs(dw - r["dwell_min"]) < 1e-6 and abs(eout / ein - r["out_in"]) < 1e-9})
        sp.createDataFrame(checks).coalesce(1).write.mode("overwrite").json(f"{a.base}/gold/q4_spotcheck")
        m["q4_spotcheck_agree"] = f"{sum(c['agree'] for c in checks)}/{len(checks)}"
    m.write()


if __name__ == "__main__":
    main()
