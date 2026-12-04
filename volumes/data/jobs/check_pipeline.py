#!/usr/bin/env python3
"""
check_pipeline.py - final validation after Silver and Gold (the last task of the Airflow DAG).

  Silver:  silver + quarantine = source rows, for all three tables
  Gold:    all tables exist; fact rows + rejects = Silver rows (the Gold row rules)
Prints "PIPELINE CHECK OK" or stops with an error (non-zero exit code, so Airflow marks the task failed).

Run:  spark-submit --master local[*] /data/jobs/check_pipeline.py
"""
import glob
import sys

if "/opt/spark/python" not in sys.path:
    sys.path.insert(0, "/opt/spark/python")
    _py4j = glob.glob("/opt/spark/python/lib/py4j-*-src.zip")
    if _py4j:
        sys.path.insert(0, _py4j[0])

from pyspark.sql import SparkSession, functions as F

SILVER, GOLD = "/food_loss/silver", "/food_loss/gold"
SOURCE_ROWS = {"food_loss": 17280, "food_balance": 5231380, "commodity_map": 174}   # source rows / CPC codes
GOLD_TABLES = ["dim_date", "dim_country", "dim_item", "fact_food_loss", "fact_food_balance", "rejects", "loss_vs_balance"]

spark = SparkSession.builder.master("local[*]").appName("check_pipeline").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
problems = []


def count(path):
    return spark.read.parquet(path).count()


silver = {}
for t, expected in SOURCE_ROWS.items():
    g, q = count(f"{SILVER}/{t}"), count(f"{SILVER}/quarantine/{t}")
    silver[t] = g
    ok = g + q == expected
    print(f"silver {t}: silver = {g} | quarantine = {q} | total = {g + q} | source = {expected} -> {'OK' if ok else 'MISMATCH'}")
    if not ok:
        problems.append(f"silver {t}")

gold = {t: count(f"{GOLD}/{t}") for t in GOLD_TABLES}
for t, n in gold.items():
    print(f"gold {t}: {n} rows")
    if n == 0:
        problems.append(f"gold {t} is empty")

rej = spark.read.parquet(f"{GOLD}/rejects")
loss_rej = rej.filter(F.col("source") == "food_loss").count()
bal_rej = rej.filter(F.col("source") == "food_balance").count()
loss_fact = spark.read.parquet(f"{GOLD}/fact_food_loss").agg(F.sum("record_count")).first()[0]
for name, lhs, rhs in [("gold loss rows", loss_fact + loss_rej, silver["food_loss"]),
                       ("gold balance rows", gold["fact_food_balance"] + bal_rej, silver["food_balance"])]:
    ok = lhs == rhs
    print(f"{name}: fact + rejects = {lhs} | silver = {rhs} -> {'OK' if ok else 'MISMATCH'}")
    if not ok:
        problems.append(name)

spark.stop()
if problems:
    sys.exit("PIPELINE CHECK FAILED: " + "; ".join(problems))
print("PIPELINE CHECK OK")
