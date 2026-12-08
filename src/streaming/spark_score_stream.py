"""Spark Structured Streaming: score live and replayed transfers, write alerts to MongoDB and Parquet.

    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \\
        src/streaming/spark_score_stream.py \\
        --watchlist data/parquet/watchlist.parquet --labels data/seeds/seeds.csv \\
        --out data/stream/v2                       # or gs://<bucket> on Dataproc

Inputs
  Kafka eth.transfers         -> source='live'    (live_listener.py)
  Kafka eth.transfers.replay  -> source='replay'  (replay_producer.py)
  Each topic runs as its own set of streaming queries with its own watermark, so
  2025 replay event times never mix with 2026 live event times.
  Static, broadcast: watchlist Parquet (graph scores), label lists CSV (FBI, OFAC,
  ScamSniffer, incident seeds), known-contract Parquet (optional).

Per source, three queries
  1. archive      every Kafka message -> <out>/bronze/stream_archive/source=/dt=/  (Parquet)
                  plus one aml.stream_metrics doc per micro-batch with Kafka-ingest -> write latency
  2. alerts       explode each edge into (from, to) keys, one broadcast equi-join to the targets:
                    LIST_HIT   address on a label list, event_time >= list_date (effective dating)
                    GRAPH_HIT  address on the graph watchlist with hop >= 1 and is_contract false
                               (contracts stay terminal, memo Section 3; --include-contracts keeps them)
  3. passthrough  Q8. Stream-stream join with watermarks: an unlisted, non-contract wallet W
                  receives asset A from a non-contract watchlist/list wallet and sends 95-105% of that amount
                  of A within 60 minutes (different tx) -> PASS_THROUGH on (out tx_hash, W)
Alerts sink (foreachBatch, queries 2 and 3)
  * MongoDB aml.alerts, _id = tx_hash:address:alert_type, unique index (tx_hash, address, alert_type),
    upsert. First-write fields (written_at, latency_s, ingest_to_write_s) use $setOnInsert.
  * Parquet <out>/gold/alerts/source=/q=/batch=<id>/ written with mode overwrite, so a retried
    batch replaces its own files.
Fields (memo Section 4): alert_id, tx_hash, edge_id, address, alert_type, source, event_time,
block_number, matched_side, counterparty, asset, asset_symbol, amount, kafka_ts, processing_time,
written_at, latency_s (= written_at - event_time), ingest_to_write_s (= written_at - kafka_ts),
watchlist {address, risk_score, hop, category, seed_source, ppr, watchlist_version},
labels {sources, categories, list_date}, passthrough {in_tx_hash, in_edge_id, out_edge_id,
source_wallet, in_amount, ratio, dwell_s}.
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SPARK_VERSION_DEFAULT = "3.5.3"
WRITER = "w4_spark_score_stream"  # aml.alerts field that marks docs written by this job
os.environ.setdefault("TZ", "UTC")
if hasattr(time, "tzset"):
    time.tzset()  # collect() returns naive datetimes in the process time zone


def build_spark(app: str, packages: str):
    from pyspark.sql import SparkSession

    b = (SparkSession.builder.appName(app)
         .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "4"))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true"))
    if os.getenv("SPARK_MASTER"):  # spark-submit / Dataproc set the master themselves
        b = b.master(os.environ["SPARK_MASTER"])
    if packages:
        b = b.config("spark.jars.packages", packages)
    return b.getOrCreate()


def join_path(base: str, *parts: str) -> str:
    return "/".join([base.rstrip("/")] + [p.strip("/") for p in parts])


# ---------------------------------------------------------------- Mongo helpers
_MONGO = {}


def mongo_coll(uri: str, db: str, coll: str):
    from pymongo import MongoClient

    if uri not in _MONGO:
        _MONGO[uri] = MongoClient(uri, serverSelectionTimeoutMS=10_000)
    return _MONGO[uri][db][coll]


def ensure_alert_indexes(uri: str, db: str) -> None:
    """Only the index the alert upsert needs. W5 owns every other index (TTL, search)."""
    coll = mongo_coll(uri, db, "alerts")
    for ix in coll.list_indexes():  # drop the pre-memo (tx_hash, address) unique index if present
        if dict(ix["key"]) == {"tx_hash": 1, "address": 1} and ix.get("unique"):
            coll.drop_index(ix["name"])
    coll.create_index([("tx_hash", 1), ("address", 1), ("alert_type", 1)], unique=True,
                      name="uniq_tx_address_type")


def _secs(a, b):
    return None if a is None or b is None else (a - b).total_seconds()


def alerts_writer(args, source: str, qname: str):
    """foreachBatch: upsert into aml.alerts, then write the same rows to gold Parquet."""
    gold = join_path(args.out, "gold", "alerts")

    def write(batch_df, batch_id: int) -> None:
        from pyspark.sql import functions as F

        rows = [r.asDict(recursive=True) for r in batch_df.collect()]  # alerts are small by design
        if not rows:
            return
        t_write = dt.datetime.utcnow()
        n_up = n_mod = 0
        if args.mongo_uri:
            from pymongo import UpdateOne

            ops = []
            for r in rows:
                aid = f"{r['tx_hash']}:{r['address']}:{r['alert_type']}"
                first = {"written_at": t_write, "latency_s": _secs(t_write, r["event_time"]),
                         "ingest_to_write_s": _secs(t_write, r["kafka_ts"]), "first_batch_id": batch_id}
                rest = {k: v for k, v in r.items() if k not in first}
                rest.update(alert_id=aid, writer=WRITER, last_batch_id=batch_id, last_seen_at=t_write)
                ops.append(UpdateOne({"_id": aid}, {"$set": rest, "$setOnInsert": first}, upsert=True))
            res = mongo_coll(args.mongo_uri, args.mongo_db, "alerts").bulk_write(ops, ordered=False)
            n_up, n_mod = res.upserted_count, res.modified_count
        t_done = dt.datetime.utcnow()
        out = (batch_df
               .withColumn("alert_id", F.concat_ws(":", "tx_hash", "address", "alert_type"))
               .withColumn("writer", F.lit(WRITER))
               .withColumn("written_at", F.lit(t_write).cast("timestamp"))
               .withColumn("latency_s", F.lit(t_write).cast("timestamp").cast("double")
                           - F.col("event_time").cast("double"))
               .withColumn("ingest_to_write_s", F.lit(t_write).cast("timestamp").cast("double")
                           - F.col("kafka_ts").cast("double")))
        out.write.mode("overwrite").parquet(join_path(gold, f"source={source}", f"q={qname}",
                                                       f"batch={batch_id}"))
        print(f"[{qname}_{source}] batch {batch_id}: {len(rows)} alert rows, mongo upserted={n_up} "
              f"modified={n_mod} in {(t_done - t_write).total_seconds():.3f}s", flush=True)
    return write


def archive_writer(args, source: str):
    """foreachBatch: append raw Kafka messages to bronze, then one stream_metrics doc."""
    path = join_path(args.out, "bronze", "stream_archive")

    def write(batch_df, batch_id: int) -> None:
        import statistics

        batch_df.persist()
        n = batch_df.count()
        if n == 0:
            batch_df.unpersist()
            return
        batch_df.write.mode("append").partitionBy("source", "dt").parquet(path)
        ts = batch_df.select("kafka_ts", "event_time").collect()
        t_write = dt.datetime.utcnow()
        batch_df.unpersist()
        ing = sorted(_secs(t_write, r["kafka_ts"]) for r in ts)
        ev = sorted(_secs(t_write, r["event_time"]) for r in ts if r["event_time"] is not None)

        def pct(xs, q):
            return round(xs[min(len(xs) - 1, int(q * (len(xs) - 1) + 0.5))], 3) if xs else None
        doc = {"_id": f"{source}:archive:{batch_id}", "source": source, "query": "archive",
               "batch_id": batch_id, "n_edges": n, "written_at": t_write,
               "kafka_ts_min": min(r["kafka_ts"] for r in ts), "kafka_ts_max": max(r["kafka_ts"] for r in ts),
               "ingest_to_write_s": {"p50": pct(ing, .5), "p95": pct(ing, .95), "max": ing[-1],
                                     "mean": round(statistics.mean(ing), 3)},
               "event_to_write_s": {"p50": pct(ev, .5), "p95": pct(ev, .95)}}
        if args.mongo_uri and args.metrics_collection:
            mongo_coll(args.mongo_uri, args.mongo_db, args.metrics_collection).replace_one(
                {"_id": doc["_id"]}, doc, upsert=True)
        print(f"[archive_{source}] batch {batch_id}: {n} edges, ingest->write p50 {doc['ingest_to_write_s']['p50']}s "
              f"p95 {doc['ingest_to_write_s']['p95']}s", flush=True)
    return write


# ---------------------------------------------------------------- main
def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:19092"))
    ap.add_argument("--live-topic", default="eth.transfers")
    ap.add_argument("--replay-topic", default="eth.transfers.replay")
    ap.add_argument("--sources", default="live,replay", help="comma list of live,replay")
    ap.add_argument("--watchlist", default=str(ROOT / "data/parquet/watchlist.parquet"),
                    help="Parquet file or dir (local or gs://). W1 gold/watchlist later")
    ap.add_argument("--watchlist-version", default=None, help="default: watchlist file name + load time")
    ap.add_argument("--labels", default=str(ROOT / "data/seeds/seeds.csv"),
                    help="comma list of label CSVs with address,source,category,list_date")
    ap.add_argument("--contracts", default=str(ROOT / "data/parquet/contract_flags.parquet"),
                    help="Parquet with address,is_contract ('' to skip)")
    ap.add_argument("--no-list-dating", action="store_true",
                    help="LIST_HIT ignores list_date (default: fires only when event_time >= list_date)")
    ap.add_argument("--include-contracts", action="store_true",
                    help="GRAPH_HIT and pass-through sources also use watchlist rows with is_contract=true")
    ap.add_argument("--out", default=str(ROOT / "data/stream/v2"),
                    help="base path: bronze/stream_archive, gold/alerts, checkpoints (local or gs://)")
    ap.add_argument("--checkpoints", default=None, help="default <out>/checkpoints")
    ap.add_argument("--mongo-uri", default=os.getenv("MONGODB_URI"))
    ap.add_argument("--mongo-uri-secret", default=None,
                    help="Secret Manager secret name holding the URI (Dataproc); read with gcloud on the driver")
    ap.add_argument("--mongo-db", default=os.getenv("MONGODB_DB", "aml"))
    ap.add_argument("--metrics-collection", default="stream_metrics", help="'' disables")
    ap.add_argument("--live-starting-offsets", default="latest", choices=["latest", "earliest"])
    ap.add_argument("--replay-starting-offsets", default="earliest", choices=["latest", "earliest"])
    ap.add_argument("--live-watermark", default="10 minutes")
    ap.add_argument("--replay-watermark", default="2 hours")
    ap.add_argument("--pt-window-min", type=int, default=60)
    ap.add_argument("--pt-lo", type=float, default=0.95)
    ap.add_argument("--pt-hi", type=float, default=1.05)
    ap.add_argument("--trigger", default="2 seconds")
    ap.add_argument("--max-offsets", type=int, default=50_000, help="maxOffsetsPerTrigger")
    ap.add_argument("--console", action="store_true", help="also print alerts to the console")
    ap.add_argument("--run-seconds", type=int, default=0, help="stop after N seconds (0 = run forever)")
    ap.add_argument("--spark-version", default=SPARK_VERSION_DEFAULT)
    ap.add_argument("--no-packages", action="store_true", help="Kafka jar supplied by spark-submit")
    args = ap.parse_args()
    ckpt = args.checkpoints or join_path(args.out, "checkpoints")
    if args.mongo_uri_secret and not args.mongo_uri:
        import subprocess

        args.mongo_uri = subprocess.run(
            ["gcloud", "secrets", "versions", "access", "latest", f"--secret={args.mongo_uri_secret}"],
            capture_output=True, text=True, check=True).stdout.strip()

    packages = "" if args.no_packages else f"org.apache.spark:spark-sql-kafka-0-10_2.12:{args.spark_version}"
    spark = build_spark("ftm-score-stream", packages)
    spark.sparkContext.setLogLevel("WARN")

    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    edge_schema = T.StructType([
        T.StructField("tx_hash", T.StringType()),
        T.StructField("edge_id", T.StringType()),
        T.StructField("block_timestamp", T.StringType()),
        T.StructField("block_number", T.LongType()),
        T.StructField("block_hash", T.StringType()),
        T.StructField("from_address", T.StringType()),
        T.StructField("to_address", T.StringType()),
        T.StructField("asset", T.StringType()),
        T.StructField("asset_symbol", T.StringType()),
        T.StructField("amount", T.DoubleType()),
        T.StructField("source_table", T.StringType()),
    ])

    # ---------------- static tables ----------------
    wl_raw = spark.read.parquet(args.watchlist)
    cols = set(wl_raw.columns)
    version = args.watchlist_version or (
        f"{args.watchlist.rstrip('/').split('/')[-1]}@{dt.datetime.utcnow():%Y-%m-%dT%H:%MZ}")
    wl = (wl_raw.select(
        F.lower("address").alias("address"),
        F.col("risk_score").cast("double").alias("risk_score"),
        F.col("hop").cast("int").alias("hop"),
        (F.col("seed_category") if "seed_category" in cols else F.col("category")).alias("category"),
        (F.col("seed_source") if "seed_source" in cols else F.lit(None).cast("string")).alias("seed_source"),
        (F.col("ppr").cast("double") if "ppr" in cols else F.lit(None).cast("double")).alias("ppr"),
        (F.col("is_contract").cast("boolean") if "is_contract" in cols else F.lit(False)).alias("is_contract"))
        .dropDuplicates(["address"]))
    wl_snap = wl.select("address", F.struct(
        "address", "risk_score", "hop", "category", "seed_source", "ppr",
        F.lit(version).alias("watchlist_version")).alias("watchlist"))

    lab = None
    for p in [x for x in args.labels.split(",") if x]:
        d = (spark.read.option("header", True).csv(p)
             .select(F.lower(F.trim("address")).alias("address"), "source", "category",
                     F.to_timestamp("list_date").alias("list_date")))
        lab = d if lab is None else lab.unionByName(d)
    labels = (lab.where(F.col("address").rlike("^0x[0-9a-f]{40}$"))
              .groupBy("address")
              .agg(F.sort_array(F.collect_set("source")).alias("sources"),
                   F.sort_array(F.collect_set("category")).alias("categories"),
                   F.min("list_date").alias("list_date")))
    lab_snap = labels.select("address", F.struct("sources", "categories", "list_date").alias("labels"),
                             F.col("list_date").alias("effective_from"))

    # targets: one row per (address, alert_type); both snapshots embedded
    wl_g = wl if args.include_contracts else wl.where(~F.col("is_contract"))
    graph_t = (wl_g.where(F.col("hop") >= 1).select("address", F.lit("GRAPH_HIT").alias("alert_type"),
                                                  F.lit(None).cast("timestamp").alias("effective_from")))
    list_t = lab_snap.select("address", F.lit("LIST_HIT").alias("alert_type"),
                             F.lit(None).cast("timestamp").alias("effective_from") if args.no_list_dating
                             else F.col("effective_from"))
    targets = (graph_t.unionByName(list_t)
               .join(wl_snap, "address", "left")
               .join(lab_snap.select("address", "labels"), "address", "left")).cache()

    # S = wallets whose outflows start a pass-through: watchlist (all hops) + label lists
    S = wl.select("address").unionByName(labels.select("address")).distinct()
    # inflow sources: S minus watchlist contracts (DEX settlements, routers and pools stay terminal)
    S_src = S if args.include_contracts else S.join(wl.where("is_contract").select("address"), "address", "left_anti")
    S_snap = (S_src.join(wl_snap, "address", "left").join(lab_snap.select("address", "labels"), "address", "left")
              .withColumnRenamed("address", "src_addr")).cache()
    blocked = S.select("address")
    if args.contracts:
        cf = spark.read.parquet(args.contracts)
        blocked = blocked.unionByName(cf.where(F.col("is_contract")).select(F.lower("address").alias("address")))
    blocked = blocked.unionByName(wl.where("is_contract").select("address")).distinct().cache()
    print(f"targets: {targets.groupBy('alert_type').count().collect()}  S={S_snap.count()}  "
          f"blocked={blocked.count()}  watchlist_version={version}", flush=True)

    if args.mongo_uri:
        ensure_alert_indexes(args.mongo_uri, args.mongo_db)
        print(f"MongoDB sink enabled ({args.mongo_db}.alerts, metrics: {args.metrics_collection or 'off'})")
    else:
        print("no MongoDB URI -> Parquet sinks only")

    def read_edges(topic: str, source: str, offsets: str):
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", args.bootstrap)
               .option("subscribe", topic)
               .option("startingOffsets", offsets)
               .option("maxOffsetsPerTrigger", args.max_offsets)
               .option("failOnDataLoss", "false")
               .load())
        return (raw.select("topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"),
                           F.col("value").cast("string").alias("value"))
                .withColumn("e", F.from_json("value", edge_schema))
                .select("topic", "partition", "offset", "kafka_ts", "value", "e.*")
                .withColumn("source", F.lit(source))
                .withColumn("event_time", F.to_timestamp("block_timestamp"))
                .withColumn("from_address", F.lower("from_address"))
                .withColumn("to_address", F.lower("to_address"))
                .withColumn("edge_id", F.coalesce("edge_id", F.concat_ws(
                    ":", "tx_hash", F.concat(F.lit("k"), F.col("partition").cast("string"), F.lit("-"),
                                             F.col("offset").cast("string")))))
                .where(F.col("tx_hash").isNotNull() & F.col("event_time").isNotNull()))

    alert_cols = ["tx_hash", "edge_id", "address", "alert_type", "source", "event_time", "block_number",
                  "matched_side", "counterparty", "asset", "asset_symbol", "amount", "kafka_ts",
                  "processing_time", "watchlist", "labels", "passthrough"]
    pt_type = T.StructType([T.StructField(n, t) for n, t in [
        ("in_tx_hash", T.StringType()), ("in_edge_id", T.StringType()), ("out_edge_id", T.StringType()),
        ("source_wallet", T.StringType()), ("in_amount", T.DoubleType()), ("ratio", T.DoubleType()),
        ("dwell_s", T.DoubleType())]])

    queries = []
    sources = {"live": (args.live_topic, args.live_starting_offsets, args.live_watermark),
               "replay": (args.replay_topic, args.replay_starting_offsets, args.replay_watermark)}
    for source in [s.strip() for s in args.sources.split(",") if s.strip()]:
        topic, offsets, wm = sources[source]

        # 1. bronze archive of every message
        arch = (read_edges(topic, source, offsets)
                .withColumn("dt", F.to_date("kafka_ts"))
                .drop("block_timestamp"))
        queries.append(arch.writeStream.queryName(f"archive_{source}")
                       .foreachBatch(archive_writer(args, source))
                       .option("checkpointLocation", join_path(ckpt, f"{source}_archive"))
                       .trigger(processingTime=args.trigger).start())

        # 2. LIST_HIT / GRAPH_HIT
        edges = read_edges(topic, source, offsets)
        sides = F.array(
            F.struct(F.lit("from").alias("matched_side"), F.col("from_address").alias("key"),
                     F.col("to_address").alias("counterparty")),
            F.struct(F.lit("to").alias("matched_side"), F.col("to_address").alias("key"),
                     F.col("from_address").alias("counterparty")))
        keyed = edges.withColumn("s", F.explode(sides)).select("*", "s.*").drop("s")
        tb = F.broadcast(targets)
        hits = (keyed.join(tb, keyed["key"] == tb["address"], "inner")
                .where(F.col("effective_from").isNull() | (F.col("event_time") >= F.col("effective_from")))
                .withColumn("processing_time", F.current_timestamp())
                .withColumn("passthrough", F.lit(None).cast(pt_type))
                .select(*alert_cols))
        queries.append(hits.writeStream.queryName(f"alerts_{source}").outputMode("append")
                       .foreachBatch(alerts_writer(args, source, "alerts"))
                       .option("checkpointLocation", join_path(ckpt, f"{source}_alerts"))
                       .trigger(processingTime=args.trigger).start())
        if args.console:
            queries.append(hits.select("alert_type", "tx_hash", "address", "matched_side", "amount",
                                       "asset_symbol", "event_time")
                           .writeStream.queryName(f"console_{source}").format("console")
                           .option("truncate", "false")
                           .option("checkpointLocation", join_path(ckpt, f"{source}_console"))
                           .trigger(processingTime=args.trigger).start())

        # 3. Q8 pass-through: stream-stream join with watermarks on both sides
        e_in = read_edges(topic, source, offsets)
        sb = F.broadcast(S_snap)
        inflow = (e_in.join(sb, e_in["from_address"] == sb["src_addr"], "inner")
                  .join(F.broadcast(blocked), e_in["to_address"] == blocked["address"], "left_anti")
                  .where(F.col("amount") > 0)
                  .select(F.col("tx_hash").alias("i_tx"), F.col("edge_id").alias("i_edge"),
                          F.col("event_time").alias("i_time"), F.col("kafka_ts").alias("i_kts"),
                          F.col("from_address").alias("i_from"), F.col("to_address").alias("i_to"),
                          F.col("asset").alias("i_asset"), F.col("amount").alias("i_amount"),
                          "watchlist", "labels")
                  .withWatermark("i_time", wm))
        e_out = read_edges(topic, source, offsets)
        outflow = (e_out.join(F.broadcast(S.withColumnRenamed("address", "s_addr")),
                              e_out["from_address"] == F.col("s_addr"), "left_anti")
                   .select(F.col("tx_hash").alias("o_tx"), F.col("edge_id").alias("o_edge"),
                           F.col("event_time").alias("o_time"), F.col("kafka_ts").alias("o_kts"),
                           F.col("block_number").alias("o_block"),
                           F.col("from_address").alias("o_from"), F.col("to_address").alias("o_to"),
                           F.col("asset").alias("o_asset"), F.col("asset_symbol").alias("o_sym"),
                           F.col("amount").alias("o_amount"))
                   .withWatermark("o_time", wm))
        cond = F.expr(f"""o_from = i_to AND o_asset = i_asset AND o_tx <> i_tx
            AND o_time >= i_time AND o_time <= i_time + interval {args.pt_window_min} minutes
            AND o_amount >= i_amount * {args.pt_lo} AND o_amount <= i_amount * {args.pt_hi}""")
        pt = (inflow.join(outflow, cond, "inner")
              .select(F.col("o_tx").alias("tx_hash"), F.col("o_edge").alias("edge_id"),
                      F.col("o_from").alias("address"), F.lit("PASS_THROUGH").alias("alert_type"),
                      F.lit(source).alias("source"), F.col("o_time").alias("event_time"),
                      F.col("o_block").alias("block_number"), F.lit("from").alias("matched_side"),
                      F.col("o_to").alias("counterparty"), F.col("o_asset").alias("asset"),
                      F.col("o_sym").alias("asset_symbol"), F.col("o_amount").alias("amount"),
                      F.greatest("i_kts", "o_kts").alias("kafka_ts"),
                      F.current_timestamp().alias("processing_time"), "watchlist", "labels",
                      F.struct(F.col("i_tx").alias("in_tx_hash"), F.col("i_edge").alias("in_edge_id"),
                               F.col("o_edge").alias("out_edge_id"), F.col("i_from").alias("source_wallet"),
                               F.col("i_amount").alias("in_amount"),
                               (F.col("o_amount") / F.col("i_amount")).alias("ratio"),
                               (F.col("o_time").cast("double") - F.col("i_time").cast("double")).alias("dwell_s")
                               ).alias("passthrough")))
        queries.append(pt.writeStream.queryName(f"passthrough_{source}").outputMode("append")
                       .foreachBatch(alerts_writer(args, source, "passthrough"))
                       .option("checkpointLocation", join_path(ckpt, f"{source}_passthrough"))
                       .trigger(processingTime=args.trigger).start())

    print(f"started {len(queries)} queries: {[q.name for q in queries]}", flush=True)
    t0 = time.time()
    try:
        if args.run_seconds:
            spark.streams.awaitAnyTermination(args.run_seconds)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    finally:
        print(f"ran {time.time() - t0:.0f}s", flush=True)
        for q in queries:
            prog = [p for p in q.recentProgress if p.get("numInputRows")]
            if prog:
                rows = sum(p["numInputRows"] for p in prog)
                busy_ms = sum(p["durationMs"].get("triggerExecution", 0) for p in prog)
                peak = max(p.get("processedRowsPerSecond") or 0 for p in prog)
                print(f"[{q.name}] {len(prog)} non-empty batches, {rows:,} input rows, "
                      f"busy {busy_ms / 1000:.1f}s -> {rows / max(busy_ms, 1) * 1000:,.0f} rows/s "
                      f"(peak batch {peak:,.0f} rows/s)", flush=True)
            if q.exception():
                print(f"[{q.name}] FAILED: {q.exception()}", flush=True)
            if q.isActive:
                q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
