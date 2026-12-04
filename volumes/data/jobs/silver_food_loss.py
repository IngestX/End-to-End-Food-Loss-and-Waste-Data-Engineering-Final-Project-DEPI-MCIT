#!/usr/bin/env python3
"""
Silver 3: Food Loss survey data (Bronze -> Silver).

Input : /food_loss/bronze/food_loss                 (17,280 rows, all columns strings)
Output: <OUT>/food_loss                             clean Silver table
        <OUT>/quarantine/food_loss                  rejected rows with a reason_code
        <OUT>/_quality/food_loss                    numbers for the quality report
        where <OUT> = /food_loss/silver, or /food_loss/silver_test with --test

Run inside worker4 (the script is at /data/jobs/ in the container):
    spark-submit --master yarn /data/jobs/silver_food_loss.py --test   # first run: safe test folder
    spark-submit --master yarn /data/jobs/silver_food_loss.py          # real run (Airflow uses this)

Decisions (same as the final notebook):
  - drop mostly-empty or unneeded columns (they stay in Bronze)
  - m49_code and year cast to int, valid years 2010-2023
  - World (m49_code 1) flagged is_aggregate, kept
  - loss_percentage cast to double; empty -> NULL_VALUE, outside 0-100 -> OUT_OF_RANGE
  - empty food_supply_stage -> "Unknown"; labels trimmed and capitalised
  - rows identical in all 18 columns: first copy kept, extra copies -> DUPLICATE
Rule (NFR-03): rows in = Silver rows + quarantine rows.
"""
import argparse
import glob
import sys

# make pyspark importable if the script is started without spark-submit
if "/opt/spark/python" not in sys.path:
    sys.path.insert(0, "/opt/spark/python")
    _py4j = glob.glob("/opt/spark/python/lib/py4j-*-src.zip")
    if _py4j:
        sys.path.insert(0, _py4j[0])

from pyspark.sql import SparkSession, Window, functions as F

SOURCE = "food_loss"
REASONS = ["MISSING_KEY", "BAD_M49", "BAD_YEAR", "NULL_VALUE", "OUT_OF_RANGE", "DUPLICATE", "UNMAPPED_ITEM"]


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--test", action="store_true", help="write to /food_loss/silver_test instead of /food_loss/silver")
    ap.add_argument("--expected", type=int, default=17280, help="row count of Data.csv (Bronze must match it)")
    return ap.parse_args()


# ---- shared helpers (same in all Silver scripts) ----
def read_bronze(spark, name):
    """Read /food_loss/bronze/<name>. Every column is a string and empty cells are "" (not null).
    Adds _raw = the original row as JSON, needed for the quarantine table."""
    raw = spark.read.parquet(f"/food_loss/bronze/{name}")
    df = spark.read.json(raw.select("raw_json").rdd.map(lambda r: r[0]))
    return df.withColumn("_raw", F.to_json(F.struct(*df.columns)))


def split_good_bad(df, source):
    """df must have a reason_code column: null = good row, a value from REASONS = rejected row."""
    bad_codes = [r[0] for r in df.filter("reason_code is not null").select("reason_code").distinct().collect()]
    assert set(bad_codes) <= set(REASONS), f"unknown reason codes: {set(bad_codes) - set(REASONS)}"
    good = df.filter(F.col("reason_code").isNull()).drop("reason_code", "_raw")
    bad = (df.filter(F.col("reason_code").isNotNull())
             .select(F.lit(source).alias("source"), "reason_code", F.col("_raw").alias("raw_json"),
                     F.current_timestamp().alias("run_ts")))
    return good, bad


def check_counts(expected_in, good, bad):
    """Row rule (NFR-03): rows in = Silver rows + quarantine rows."""
    g, b = good.count(), bad.count()
    print(f"in = {expected_in} | silver = {g} | quarantine = {b} | silver + quarantine = {g + b}")
    assert expected_in == g + b, "ROW COUNT MISMATCH: a join or unpivot changed the number of rows"
    print("row rule OK")
    return g, b


def write_parquet(df, path):
    df.write.mode("overwrite").parquet(path)
    print("written:", path)


# ---- Silver 3 logic ----
def build_checked(loss):
    """Return df_checked: output columns + _raw + reason_code (null = good row)."""
    orig_cols = [c for c in loss.columns if c not in ("_raw", "_source_file")]
    dup_window = Window.partitionBy(*orig_cols).orderBy(F.lit(1))   # identical rows: any copy can be first

    step = (loss
            .withColumn("m49_int", F.expr("try_cast(m49_code AS INT)"))
            .withColumn("year_int", F.expr("try_cast(year AS INT)"))
            .withColumn("loss_pct", F.expr("try_cast(loss_percentage AS DOUBLE)"))
            .withColumn("is_aggregate", (F.col("country") == "World") | (F.col("m49_int") == 1))
            .withColumn("stage_clean",
                        F.when(F.trim(F.col("food_supply_stage")) == "", "Unknown")
                         .otherwise(F.initcap(F.trim(F.col("food_supply_stage")))))
            .withColumn("dup_rank", F.row_number().over(dup_window)))

    reason = (F.when((F.trim(F.col("m49_code")) == "") | (F.trim(F.col("cpc_code")) == "")
                     | (F.trim(F.col("country")) == ""), "MISSING_KEY")
               .when(F.col("m49_int").isNull(), "BAD_M49")
               .when(F.col("year_int").isNull() | ~F.col("year_int").between(2010, 2023), "BAD_YEAR")
               .when(F.col("loss_pct").isNull(), "NULL_VALUE")
               .when((F.col("loss_pct") < 0) | (F.col("loss_pct") > 100), "OUT_OF_RANGE")
               .when(F.col("dup_rank") > 1, "DUPLICATE"))

    return (step.withColumn("reason_code", reason)
                .select(F.col("m49_int").alias("m49_code"), "country", "cpc_code", "commodity",
                        F.col("year_int").alias("year"), F.col("loss_pct").alias("loss_percentage"),
                        F.col("stage_clean").alias("food_supply_stage"), "activity",
                        "method_data_collection", "reference", "is_aggregate", "_raw", "reason_code"))


def quality_report(spark, loss, good, bad, rows_in):
    """Numbers for the quality report, one row per metric."""
    reasons = {r["reason_code"]: r["count"] for r in bad.groupBy("reason_code").count().collect()}
    good_n = good.count()
    empties = good.select([
        F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == ""), 1).otherwise(0)).alias(c)
        for c in good.columns]).first()
    metrics = [("rows_in", rows_in), ("rows_silver", good_n), ("rows_quarantine", bad.count()),
               ("stage_empty_set_to_unknown", loss.filter(F.trim(F.col("food_supply_stage")) == "").count())]
    metrics += [(f"quarantine_{k}", v) for k, v in sorted(reasons.items())]
    metrics += [(f"empty_pct_{c}", round(empties[c] / good_n * 100, 2)) for c in good.columns]
    return (spark.createDataFrame([(SOURCE, k, float(v)) for k, v in metrics], ["source", "metric", "value"])
                 .withColumn("run_ts", F.current_timestamp()))


def main():
    args = parse_args()
    out = "/food_loss/silver_test" if args.test else "/food_loss/silver"
    print(f"output folder: {out}")

    spark = SparkSession.builder.appName("silver_food_loss").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    loss = read_bronze(spark, "food_loss").persist()
    rows_in = loss.count()
    assert rows_in == args.expected, f"Bronze has {rows_in} rows, expected {args.expected} (re-run bronze_load.py?)"

    df_checked = build_checked(loss).persist()          # computed once, reused by counts and writes
    good, bad = split_good_bad(df_checked, SOURCE)
    check_counts(rows_in, good, bad)
    bad.groupBy("reason_code").count().show()
    good.printSchema()

    write_parquet(good, f"{out}/{SOURCE}")
    write_parquet(bad, f"{out}/quarantine/{SOURCE}")
    write_parquet(quality_report(spark, loss, good, bad, rows_in), f"{out}/_quality/{SOURCE}")

    df_checked.unpersist()
    loss.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
