"""Spark Structured Streaming: score eth.transfers against a broadcast watchlist.

    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
        src/streaming/spark_score_stream.py \
        --watchlist data/stream/synthetic/watchlist.parquet

(or `python src/streaming/spark_score_stream.py ...` -- the script adds the
Kafka package itself when launched with plain python).

Pipeline
  Kafka eth.transfers (JSON edges)
    -> parse + watermark on event_time (block_timestamp)
    -> explode each edge into (side='from', from_address) and (side='to', to_address)
       keys, then one broadcast equi-join to the watchlist ("from OR to" match,
       single Kafka scan, no nested-loop join)
    -> alerts: tx_hash, event_time, matched_side, address, risk_score, hop,
       category, amount, asset, kafka_ts, processing_time, latency_s
    -> 5-minute tumbling window count of alerts per category (event time)
Sinks
  * console (alerts + window counts)
  * Parquet: <out>/alerts/ and <out>/alert_counts_5m/ (checkpoints under <out>/checkpoints/)
  * MongoDB (optional, if MONGODB_URI is set): db aml, collection alerts,
    upsert on (tx_hash, address) via foreachBatch.
latency_s           = processing_time - event_time   (meaningful for live data or
                      replays run with --rebase-to-now)
pipeline_latency_s  = processing_time - kafka ingest timestamp (always meaningful)
processing_time is Spark's micro-batch timestamp (current_timestamp()).
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SPARK_VERSION_DEFAULT = "3.5.3"


def build_spark(app: str, packages: str):
    from pyspark.sql import SparkSession

    return (SparkSession.builder.appName(app)
            .master(os.getenv("SPARK_MASTER", "local[*]"))
            .config("spark.jars.packages", packages)
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
            .getOrCreate())


def mongo_sink(uri: str):
    """foreachBatch writer: upsert alerts into aml.alerts keyed by (tx_hash, address)."""
    def write(batch_df, batch_id: int) -> None:
        from pymongo import MongoClient, UpdateOne

        rows = [r.asDict() for r in batch_df.collect()]  # alert volume is small by design
        if not rows:
            return
        ops = [UpdateOne({"tx_hash": r["tx_hash"], "address": r["address"]},
                         {"$set": {**r, "batch_id": batch_id}}, upsert=True) for r in rows]
        with MongoClient(uri, serverSelectionTimeoutMS=10_000) as client:
            coll = client["aml"]["alerts"]
            coll.create_index([("tx_hash", 1), ("address", 1)], unique=True)
            res = coll.bulk_write(ops, ordered=False)
        print(f"[mongo] batch {batch_id}: upserted={res.upserted_count} modified={res.modified_count}")
    return write


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:19092"))
    ap.add_argument("--topic", default="eth.transfers")
    ap.add_argument("--watchlist", default=str(ROOT / "data/stream/synthetic/watchlist.parquet"))
    ap.add_argument("--out", default=str(ROOT / "data/stream"), help="base dir for alerts/ and checkpoints/")
    ap.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    ap.add_argument("--watermark", default="10 minutes")
    ap.add_argument("--trigger", default="2 seconds")
    ap.add_argument("--max-offsets", type=int, default=50_000, help="maxOffsetsPerTrigger")
    ap.add_argument("--no-parquet", action="store_true", help="console sink only (e.g. no winutils on Windows)")
    ap.add_argument("--run-seconds", type=int, default=0, help="stop after N seconds (0 = run forever)")
    ap.add_argument("--spark-version", default=SPARK_VERSION_DEFAULT)
    args = ap.parse_args()

    packages = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{args.spark_version}"
    spark = build_spark("follow-the-money-stream", packages)
    spark.sparkContext.setLogLevel("WARN")

    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    edge_schema = T.StructType([
        T.StructField("tx_hash", T.StringType()),
        T.StructField("block_timestamp", T.StringType()),
        T.StructField("block_number", T.LongType()),
        T.StructField("from_address", T.StringType()),
        T.StructField("to_address", T.StringType()),
        T.StructField("asset", T.StringType()),
        T.StructField("asset_symbol", T.StringType()),
        T.StructField("amount", T.DoubleType()),
        T.StructField("source_table", T.StringType()),
    ])

    # ---- static watchlist (broadcast) ----
    wl = (spark.read.parquet(args.watchlist)
          .select(F.lower("address").alias("address"),
                  F.col("risk_score").cast("double").alias("risk_score"),
                  F.col("hop").cast("int").alias("hop"),
                  F.col("seed_category").alias("category"),
                  "seed_source")
          .dropDuplicates(["address"]))
    wl.cache()
    print(f"watchlist rows: {wl.count()}")
    wl_b = F.broadcast(wl)

    # ---- stream ----
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.topic)
           .option("startingOffsets", args.starting_offsets)
           .option("maxOffsetsPerTrigger", args.max_offsets)
           .option("failOnDataLoss", "false")
           .load())

    edges = (raw.select(F.col("timestamp").alias("kafka_ts"),
                        F.from_json(F.col("value").cast("string"), edge_schema).alias("e"))
             .select("kafka_ts", "e.*")
             .withColumn("event_time", F.to_timestamp("block_timestamp"))
             .withColumn("from_address", F.lower("from_address"))
             .withColumn("to_address", F.lower("to_address"))
             .where(F.col("tx_hash").isNotNull() & F.col("event_time").isNotNull())
             .withWatermark("event_time", args.watermark))

    # "from OR to" match with one Kafka scan and one broadcast hash join: explode
    # each edge into its two (side, address) keys, then equi-join. (A union of two
    # joins works too but makes Spark read the topic twice.)
    sides = F.array(
        F.struct(F.lit("from").alias("matched_side"), F.col("from_address").alias("key"),
                 F.col("to_address").alias("counterparty")),
        F.struct(F.lit("to").alias("matched_side"), F.col("to_address").alias("key"),
                 F.col("from_address").alias("counterparty")))
    keyed = edges.withColumn("s", F.explode(sides)).select("*", "s.*").drop("s")
    matched = keyed.join(wl_b, keyed["key"] == wl_b["address"], "inner")
    alerts = (matched
              .withColumn("processing_time", F.current_timestamp())
              .withColumn("latency_s", F.col("processing_time").cast("double") - F.col("event_time").cast("double"))
              .withColumn("pipeline_latency_s",
                          F.col("processing_time").cast("double") - F.col("kafka_ts").cast("double"))
              .select("tx_hash", "event_time", "block_number", "matched_side", "address", "counterparty",
                      "risk_score", "hop", "category", "seed_source", "amount", "asset", "asset_symbol",
                      "kafka_ts", "processing_time", "latency_s", "pipeline_latency_s"))

    counts = (alerts.groupBy(F.window("event_time", "5 minutes").alias("w"), "category")
              .agg(F.count("*").alias("alerts"), F.sum("amount").alias("amount_sum"),
                   F.max("risk_score").alias("max_risk"))
              .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                      "category", "alerts", "amount_sum", "max_risk"))

    out = Path(args.out)
    ckpt = out / "checkpoints"
    queries = []
    queries.append(alerts.writeStream.queryName("alerts_console").outputMode("append").format("console")
                   .option("truncate", "false").option("numRows", 20)
                   .option("checkpointLocation", str(ckpt / "alerts_console"))
                   .trigger(processingTime=args.trigger).start())
    queries.append(counts.writeStream.queryName("counts_console").outputMode("update").format("console")
                   .option("truncate", "false")
                   .option("checkpointLocation", str(ckpt / "counts_console"))
                   .trigger(processingTime=args.trigger).start())
    if not args.no_parquet:
        queries.append(alerts.writeStream.queryName("alerts_parquet").outputMode("append").format("parquet")
                       .option("path", str(out / "alerts"))
                       .option("checkpointLocation", str(ckpt / "alerts_parquet"))
                       .trigger(processingTime=args.trigger).start())
        # append mode: a window is emitted once the watermark passes its end
        queries.append(counts.writeStream.queryName("counts_parquet").outputMode("append").format("parquet")
                       .option("path", str(out / "alert_counts_5m"))
                       .option("checkpointLocation", str(ckpt / "counts_parquet"))
                       .trigger(processingTime=args.trigger).start())
    mongo_uri = os.getenv("MONGODB_URI")
    if mongo_uri:
        queries.append(alerts.writeStream.queryName("alerts_mongo").outputMode("append")
                       .foreachBatch(mongo_sink(mongo_uri))
                       .option("checkpointLocation", str(ckpt / "alerts_mongo"))
                       .trigger(processingTime=args.trigger).start())
        print("MongoDB sink enabled (aml.alerts)")
    else:
        print("MONGODB_URI not set -> MongoDB sink disabled")

    print(f"started {len(queries)} queries: {[q.name for q in queries]}")
    try:
        if args.run_seconds:
            spark.streams.awaitAnyTermination(args.run_seconds)  # seconds in PySpark
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    finally:
        for q in queries:
            prog = [p for p in q.recentProgress if p.get("numInputRows")]
            if prog:  # throughput over non-empty micro-batches (recentProgress keeps ~100)
                rows = sum(p["numInputRows"] for p in prog)
                busy_ms = sum(p["durationMs"].get("triggerExecution", 0) for p in prog)
                peak = max(p.get("processedRowsPerSecond") or 0 for p in prog)
                print(f"[{q.name}] {len(prog)} non-empty batches, {rows:,} input rows, "
                      f"busy {busy_ms / 1000:.1f}s -> {rows / max(busy_ms, 1) * 1000:,.0f} rows/s "
                      f"(peak batch {peak:,.0f} rows/s)")
            if q.isActive:
                q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
