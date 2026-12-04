#!/usr/bin/env python3
"""
bronze_load.py  -  Spark batch job: Kafka topics -> HDFS Bronze (raw, unchanged).

Reads each topic from the earliest to the latest offset and writes Parquet to
  /food_loss/bronze/food_loss/
  /food_loss/bronze/food_balance/
with the original JSON payload plus Kafka metadata and a load timestamp.
Overwrite mode makes the job idempotent: re-running never duplicates rows.
Per-partition offsets read in this run are appended to /food_loss/bronze/_runs/.

Run (from worker1):
  spark-submit --master yarn /tmp/bronze_load.py \
      --expect-loss 17280 --expect-balance 373692
"""
import argparse, sys
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--bootstrap", default="kafka:9092")
ap.add_argument("--bronze", default="/food_loss/bronze")
ap.add_argument("--expect-loss", type=int)      # row count printed by the producer
ap.add_argument("--expect-balance", type=int)
a = ap.parse_args()

spark = SparkSession.builder.appName("bronze_load_kafka_to_hdfs").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

SOURCES = {"food_loss_raw": ("food_loss", a.expect_loss),
           "food_balance_raw": ("food_balance", a.expect_balance)}
failed = False

for topic, (name, expected) in SOURCES.items():
    raw = (spark.read.format("kafka")
           .option("kafka.bootstrap.servers", a.bootstrap)
           .option("subscribe", topic)
           .option("startingOffsets", "earliest")
           .option("endingOffsets", "latest")
           .load())

    bronze = (raw.select(
                  F.col("topic"), F.col("partition"), F.col("offset"),
                  F.col("timestamp").alias("kafka_timestamp"),
                  F.col("value").cast("string").alias("raw_json"))
              .withColumn("load_ts", F.current_timestamp()))

    out = f"{a.bronze}/{name}"
    bronze.write.mode("overwrite").parquet(out)          # idempotent

    written = spark.read.parquet(out)
    n = written.count()

    offsets = (written.groupBy("topic", "partition")
               .agg(F.min("offset").alias("first_offset"),
                    F.max("offset").alias("last_offset"),
                    F.count("*").alias("rows"))
               .withColumn("run_ts", F.current_timestamp()))
    offsets.write.mode("append").json(f"{a.bronze}/_runs")
    print(f"\n=== {topic} -> {out} ===")
    offsets.orderBy("partition").show(truncate=False)

    status = "n/a (no expected count given)"
    if expected is not None:
        status = "OK" if n == expected else f"MISMATCH (expected {expected})"
        failed |= (n != expected)
    print(f"{topic}: {n} rows landed, reconciliation: {status}")

spark.stop()
if failed:
    sys.exit("Row-count reconciliation FAILED")
