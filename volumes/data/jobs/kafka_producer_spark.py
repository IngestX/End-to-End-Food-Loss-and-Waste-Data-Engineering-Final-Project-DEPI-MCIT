#!/usr/bin/env python3
"""
kafka_producer_spark.py - publish the raw FAO sources to Kafka with PySpark
(no extra Python packages: uses Spark's built-in Kafka connector).

  food_loss_raw     <- /data/raw/Data.csv
  food_balance_raw  <- /data/raw/FoodBalanceSheets_E_All_Data_NOFLAG.csv
                       + every CSV in /data/raw/lookups/

Each CSV row -> one JSON message. Every value stays a string (nothing cleaned or cast).
Metadata added: _source_file.

Run inside worker4 (Kafka advertises kafka:9092):
  spark-submit --master local[*] /data/jobs/kafka_producer_spark.py
Use --skip-loss if food_loss_raw is already published (avoids duplicate messages).
"""
import argparse, glob, os
from functools import reduce
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--bootstrap", default="kafka:9092")
ap.add_argument("--loss-csv", default="/data/raw/Data.csv")
ap.add_argument("--fbs-main", default="/data/raw/FoodBalanceSheets_E_All_Data_NOFLAG.csv")
ap.add_argument("--lookups-dir", default="/data/raw/lookups")
ap.add_argument("--loss-topic", default="food_loss_raw")
ap.add_argument("--balance-topic", default="food_balance_raw")
ap.add_argument("--skip-loss", action="store_true")
ap.add_argument("--skip-balance", action="store_true")
a = ap.parse_args()

spark = SparkSession.builder.appName("kafka_producer_spark").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def read_raw(path):
    """CSV with every column as string; empty cells stay empty strings (not null)."""
    df = (spark.read.option("header", True).option("inferSchema", False)
          .option("multiLine", True).option("escape", '"')
          .option("nullValue", "__NO_NULLS__")
          .csv("file://" + path))
    df = df.toDF(*[c.strip() for c in df.columns])   # FAO headers can carry stray spaces
    return df.withColumn("_source_file", F.lit(os.path.basename(path)))


def to_msgs(df):
    return df.select(F.to_json(F.struct(*df.columns),
                               {"ignoreNullFields": "false"}).alias("value"))


def publish(msgs, topic):
    (msgs.write.format("kafka")
         .option("kafka.bootstrap.servers", a.bootstrap)
         .option("topic", topic).save())


n_loss = n_bal = None

if not a.skip_loss:
    msgs = to_msgs(read_raw(a.loss_csv))
    n_loss = msgs.count()
    publish(msgs, a.loss_topic)
    print(f"{a.loss_topic}: {n_loss} rows published")

if not a.skip_balance:
    files = [a.fbs_main] + sorted(glob.glob(os.path.join(a.lookups_dir, "*.csv")))
    parts = []
    for path in files:
        try:
            df = read_raw(path)
            n = df.count()
        except Exception as e:                       # e.g. a completely empty lookup file
            print(f"   {os.path.basename(path)}: skipped ({type(e).__name__})")
            continue
        print(f"   {os.path.basename(path)}: {n} rows")
        if n > 0:
            parts.append(to_msgs(df))
    msgs = reduce(lambda x, y: x.unionByName(y), parts)
    n_bal = msgs.count()
    publish(msgs, a.balance_topic)
    print(f"{a.balance_topic}: {n_bal} rows published")

print("\nFor the Bronze job use:", end=" ")
print(f"--expect-loss {n_loss if n_loss is not None else 17280} "
      f"--expect-balance {n_bal if n_bal is not None else '<balance count>'}")
spark.stop()