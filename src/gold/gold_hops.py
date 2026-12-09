"""Gold hops: iterative, time-respecting frontier expansion per incident (hops 1..H).

usage: spark-submit gold_hops.py --base gs://ftm-aml-2ca76245 --run prod [--data-end 2025-02-01] [--tag jan]

Algorithm (memo Section 3, step 3). One pass over silver/transfers per hop:
  frontier(address, incident_id, arrive_ts) is joined (broadcast) to transfers on from = address
  with ts >= arrive_ts. Receivers become the next frontier when they are reached for the first time
  or earlier than before. Seeds start at their start_ts (hop 0).
Pruning for frontier wallets at hop >= 1 (they are recorded, never expanded):
  - hubs: > 500 distinct receivers in [incident start, window end)
  - contracts: address in crypto_ethereum.contracts (bronze/contracts)
  - labelled wallets outside this incident's seed set (other lists, exits, other incidents)
Edges to the zero address are dropped. Dust (eth_eq < 1e-9) is dropped unless the run keeps it.

Runs (RUNS below):
  ask_twice    Bybit seeds from the November seeds.csv (52), Feb 21 00:00 - Mar 11 00:00, hops <= 2,
               November blocked set (seeds.csv addresses), dust kept: reproduces F10 (7,161).
  prod         all incidents (Bybit 52, Phemex 5, Infini 2 verified seeds), incident date -> Apr 1, hops 3.
  backtest_a   Bybit exploiter only from 2025-02-21 14:16:11, hops 3. FBI wallets are held out (expandable).
  backtest_b   Phemex exploiter only from 2025-01-23 00:00, hops 3. Phemex laundering wallets held out.
  naive_a      backtest_a with no hub, contract or label pruning (the "flag everyone downstream" rule).
Outputs: gold/hop_edges/run=<run>/, gold/hop_nodes/run=<run>/, metrics in gold/metrics/.
"""
from __future__ import annotations

import argparse
import sys
import time

from pyspark.sql import functions as F

sys.path.insert(0, ".")
from sparkjob import ZERO, Metrics, spark  # noqa: E402

HUB_DEG = 500
BYBIT, PHEMEX, INFINI = "bybit_2025_02_21", "phemex_2025_01_23", "infini_2025_02_24"
INC_START = {BYBIT: "2025-02-21 00:00:00", PHEMEX: "2025-01-23 00:00:00", INFINI: "2025-02-24 00:00:00"}
BYBIT_EXPLOITER = "0x47666fab8bd0ac7003bce3f5c3585383f09486e2"
PHEMEX_EXPLOITER = "0x5b34414e95a8b8d0b16a39baf5b97cec1d517e22"

RUNS = {
    "ask_twice": dict(incidents=[BYBIT], seeds="nov", hops=2, end="2025-03-11 00:00:00",
                      keep_dust=True, blocked="nov", prune=True),
    "prod": dict(incidents=[BYBIT, PHEMEX, INFINI], seeds="all", hops=3, end="2025-04-01 00:00:00",
                 keep_dust=False, blocked="labels", prune=True),
    "backtest_a": dict(incidents=[BYBIT], seeds=[BYBIT_EXPLOITER], hops=3, end="2025-04-01 00:00:00",
                       keep_dust=False, blocked="labels", prune=True),
    "backtest_b": dict(incidents=[PHEMEX], seeds=[PHEMEX_EXPLOITER], hops=3, end="2025-04-01 00:00:00",
                       keep_dust=False, blocked="labels", prune=True),
    "naive_a": dict(incidents=[BYBIT], seeds=[BYBIT_EXPLOITER], hops=3, end="2025-04-01 00:00:00",
                    keep_dust=False, blocked="none", prune=False),
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    ap.add_argument("--run", required=True, choices=list(RUNS))
    ap.add_argument("--data-end", default="", help="cap the data window, e.g. 2025-02-01 (runtime test)")
    ap.add_argument("--tag", default="")
    a = ap.parse_args()
    cfg = RUNS[a.run]
    run_id = a.run + (f"_{a.tag}" if a.tag else "")
    sp = spark(f"gold_hops_{run_id}")
    m = Metrics(sp, "gold_hops", a.base, run_id)
    end = cfg["end"] if not a.data_end else min(cfg["end"], a.data_end + " 00:00:00")
    start = min(INC_START[i] for i in cfg["incidents"])

    t = sp.read.parquet(f"{a.base}/silver/transfers")
    t = t.where((F.col("ts") >= F.lit(start).cast("timestamp")) & (F.col("ts") < F.lit(end).cast("timestamp")))
    # partition pruning on block_date (ts alone forces a scan of every partition)
    t = t.where((F.col("block_date") >= F.lit(start[:10]).cast("date")) & (F.col("block_date") <= F.lit(end[:10]).cast("date")))
    if not cfg["keep_dust"]:
        t = t.where("not is_dust")
    # hop passes read 3 narrow columns (about a third of the bytes of a full row); the kept
    # (from, to, ts) keys are joined back to the full silver rows once at the end
    full = t.select("edge_id", "tx_hash", "ts", "from", "to", "asset", "symbol", "amount", "eth_eq", "usd")
    edges = t.select("ts", F.col("from").alias("src"), F.col("to").alias("dst"))
    m["window"] = [start, end]
    m["input_rows"] = edges.count()

    lab = sp.read.parquet(f"{a.base}/silver/labels")
    inc_df = sp.createDataFrame([(i, INC_START[i]) for i in cfg["incidents"]], "incident_id string, inc_start string") \
        .withColumn("inc_start", F.to_timestamp("inc_start"))
    # seeds
    if cfg["seeds"] == "nov":
        seeds = lab.where(F.col("nov_seed") & (F.col("incident_id") == BYBIT)).select("address", "incident_id")
    elif cfg["seeds"] == "all":
        seeds = lab.where(F.col("incident_id").isin(cfg["incidents"]) & (F.col("category") == "hack_proceeds")
                          & (F.col("source").startswith("incident_") | F.col("source").startswith("fbi_")
                             | F.col("source").startswith("public_reporting"))).select("address", "incident_id")
    else:
        seeds = sp.createDataFrame([(s, cfg["incidents"][0]) for s in cfg["seeds"]], "address string, incident_id string")
    seeds = seeds.dropDuplicates().join(inc_df, "incident_id") \
        .withColumn("arrive_ts", F.when(F.col("address") == BYBIT_EXPLOITER,
                                        F.to_timestamp(F.lit("2025-02-21 14:16:11")))
                    .otherwise(F.col("inc_start")) if a.run != "ask_twice" else F.col("inc_start"))
    seeds = seeds.select("address", "incident_id", "inc_start", "arrive_ts").persist()
    m["seeds"] = {r.incident_id: r.n for r in seeds.groupBy("incident_id").agg(F.count("*").alias("n")).collect()}

    # blocked label set (never expanded at hop >= 1), per incident
    if cfg["blocked"] == "nov":
        blocked = lab.where("nov_seed").select("address").distinct().crossJoin(inc_df.select("incident_id"))
    elif cfg["blocked"] == "labels":
        blocked = (lab.select("address", F.col("incident_id").alias("lab_inc")).crossJoin(inc_df.select("incident_id"))
                   .where(F.col("lab_inc").isNull() | (F.col("lab_inc") != F.col("incident_id")))
                   .select("address", "incident_id").distinct())
        # held-out positives of a backtest carry this incident's id, so they stay expandable
    else:
        blocked = sp.createDataFrame([], "address string, incident_id string")
    blocked = F.broadcast(blocked.withColumn("label_blocked", F.lit(True)).persist())
    contracts = sp.read.parquet(f"{a.base}/bronze/contracts/").select("address").withColumn("is_contract", F.lit(True))

    tmp = f"{a.base}/gold/_tmp/{run_id}"

    def cut(df, name):
        """Write and re-read: cuts the query plan. Iterative self-joins otherwise grow the plan each hop;
        prod died in hop 3 twice (driver heap)."""
        df.write.mode("overwrite").parquet(f"{tmp}/{name}")
        return sp.read.parquet(f"{tmp}/{name}")

    best = seeds.select("address", "incident_id", F.col("arrive_ts").alias("best_ts"), F.lit(0).alias("hop_min"))
    frontier = seeds.select("address", "incident_id", "inc_start", "arrive_ts")
    node_flags = []
    kept_all = None
    hop_stats = []
    for k in range(1, cfg["hops"] + 1):
        th = time.time()
        fr = cut(frontier, f"frontier_{k}")
        n_fr = fr.count()
        if k > 1 and cfg["prune"]:
            # contract and label flags for frontier wallets
            fr = (fr.join(contracts.join(F.broadcast(fr.select("address").distinct()), "address"), "address", "left")
                  .join(blocked, ["address", "incident_id"], "left"))
        else:
            fr = fr.withColumn("is_contract", F.lit(None).cast("boolean")).withColumn("label_blocked", F.lit(None).cast("boolean"))
        fr = cut(fr, f"frontier_flags_{k}")
        bc = F.broadcast if n_fr < 2_000_000 else (lambda d: d)   # naive runs can outgrow a broadcast
        cand = edges.join(bc(fr.select("address", "incident_id", "inc_start", "arrive_ts",
                                                "is_contract", "label_blocked")),
                          edges.src == F.col("address"))
        if k > 1 and cfg["prune"]:
            deg = (cand.where(F.col("ts") >= F.col("inc_start"))
                   .groupBy("address", "incident_id").agg(F.countDistinct("dst").alias("n_receivers_window")))
            flags = (fr.join(deg, ["address", "incident_id"], "left")
                     .withColumn("n_receivers_window", F.coalesce("n_receivers_window", F.lit(0)))
                     .withColumn("is_hub", F.col("n_receivers_window") > HUB_DEG)
                     .withColumn("expanded", ~(F.coalesce("is_contract", F.lit(False))
                                               | F.coalesce("label_blocked", F.lit(False)) | F.col("is_hub")))
                     .select("address", "incident_id", F.lit(k - 1).alias("at_hop"), "is_contract", "label_blocked",
                             "is_hub", "n_receivers_window", "expanded"))
            flags = cut(flags, f"flags_{k}")
            node_flags.append(flags)
            ok = flags.where("expanded").select("address", "incident_id")
            cand = cand.join(F.broadcast(ok), ["address", "incident_id"])
        kept = (cand.where((F.col("ts") >= F.col("arrive_ts")) & (F.col("dst") != ZERO))
                .select("incident_id", F.lit(k).alias("hop"),
                        F.col("arrive_ts").alias("sender_first_tainted_ts"),
                        F.col("src").alias("from"), F.col("dst").alias("to"), "ts").distinct())
        kept = cut(kept, f"kept_{k}")
        n_kept = kept.count()
        arr = kept.groupBy(F.col("to").alias("address"), "incident_id").agg(F.min("ts").alias("ts_k"))
        nxt = (arr.join(best, ["address", "incident_id"], "left")
               .where(F.col("best_ts").isNull() | (F.col("ts_k") < F.col("best_ts")))
               .select("address", "incident_id", "ts_k", "best_ts", "hop_min"))
        nxt = cut(nxt, f"nxt_{k}")
        n_new = nxt.where("best_ts is null").count()
        best = (best.join(nxt.select("address", "incident_id", "ts_k"), ["address", "incident_id"], "left")
                .select("address", "incident_id", F.coalesce(F.least("best_ts", "ts_k"), "best_ts").alias("best_ts"),
                        "hop_min")
                .unionByName(nxt.where("best_ts is null")
                             .select("address", "incident_id", F.col("ts_k").alias("best_ts"),
                                     F.lit(k).alias("hop_min"))))
        best = cut(best, f"best_{k}")
        frontier = nxt.join(inc_df, "incident_id").select("address", "incident_id", "inc_start",
                                                           F.col("ts_k").alias("arrive_ts"))
        kept_all = kept if kept_all is None else kept_all.unionByName(kept)
        hs = {"hop": k, "frontier_in": n_fr, "edge_keys_kept": n_kept, "new_wallets": n_new,
              "next_frontier": nxt.count(), "seconds": round(time.time() - th, 1)}
        if node_flags and k > 1:
            fl = node_flags[-1].agg(F.sum(F.col("is_hub").cast("int")).alias("hubs"),
                                    F.sum(F.coalesce("is_contract", F.lit(False)).cast("int")).alias("contracts"),
                                    F.sum(F.coalesce("label_blocked", F.lit(False)).cast("int")).alias("labelled"),
                                    F.sum(F.col("expanded").cast("int")).alias("expanded")).first()
            hs.update({"pruned_hubs": fl.hubs, "pruned_contracts": fl.contracts,
                       "pruned_labelled": fl.labelled, "expanded": fl.expanded})
        hop_stats.append(hs)
        print(f"[hop] {run_id} {hs}", flush=True)
    m["hops"] = hop_stats

    out = f"{a.base}/gold"
    # an edge can be kept twice when a wallet is re-reached earlier at a deeper hop; keep its lowest hop
    from pyspark.sql import Window
    w = Window.partitionBy("incident_id", "from", "to", "ts").orderBy("hop")
    kept_all = cut(kept_all.withColumn("_r", F.row_number().over(w)).where("_r = 1").drop("_r"), "kept_all")
    nk = kept_all.count()
    kb = F.broadcast if nk < 3_000_000 else (lambda d: d)
    kept_all = (full.join(kb(kept_all), ["from", "to", "ts"])
                .select("edge_id", "incident_id", "hop", "sender_first_tainted_ts", "from", "to", "ts", "tx_hash",
                        "asset", "symbol", "amount", "eth_eq", "usd"))
    kept_all.write.mode("overwrite").parquet(f"{out}/hop_edges/run={run_id}")
    nodes = best
    if node_flags:
        fl = node_flags[0]
        for f2 in node_flags[1:]:
            fl = fl.unionByName(f2)
        fl = fl.groupBy("address", "incident_id").agg(
            F.max(F.col("is_hub").cast("int")).cast("boolean").alias("is_hub"),
            F.max(F.col("expanded").cast("int")).cast("boolean").alias("expanded"),
            F.max("n_receivers_window").alias("n_receivers_window"))
        nodes = nodes.join(fl, ["address", "incident_id"], "left")
    n_best = best.count()
    bc = F.broadcast if n_best < 2_000_000 else (lambda d: d)
    nodes = (nodes.join(contracts.join(bc(best.select("address").distinct()), "address"), "address", "left")
             .withColumn("is_contract", F.coalesce("is_contract", F.lit(False)))
             .join(seeds.select("address", "incident_id", F.lit(True).alias("is_seed")), ["address", "incident_id"], "left")
             .withColumn("is_seed", F.coalesce("is_seed", F.lit(False)))
             .withColumnRenamed("best_ts", "first_tainted_ts"))
    nodes.write.mode("overwrite").parquet(f"{out}/hop_nodes/run={run_id}")

    n = sp.read.parquet(f"{out}/hop_nodes/run={run_id}")
    m["wallets_by_hop"] = {f"{r.incident_id}/hop{r.hop_min}": r.n for r in
                           n.where("not is_seed").groupBy("incident_id", "hop_min").agg(F.count("*").alias("n")).collect()}
    m["wallets_total_nonseed"] = n.where("not is_seed").count()
    m["hop_edges_rows"] = sp.read.parquet(f"{out}/hop_edges/run={run_id}").count()
    m.write()


if __name__ == "__main__":
    main()
