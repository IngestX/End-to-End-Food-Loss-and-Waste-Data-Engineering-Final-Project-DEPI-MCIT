#!/usr/bin/env python3
"""
Gold: galaxy schema (two fact tables, three shared dimensions). Silver -> Gold.

Input : /food_loss/silver/{food_loss, food_balance, commodity_map}
Output: <OUT>/dim_date, dim_country, dim_item, fact_food_loss, fact_food_balance, rejects, loss_vs_balance
        <OUT>/_quality/gold                 row counts for the quality report
        /data/sql/gold_tables.sql           Hive CREATE EXTERNAL TABLE statements (run in beeline or DBeaver)
        where <OUT> = /food_loss/gold, or /food_loss/gold_test with --test

Run inside worker4 (the script is at /data/jobs/ in the container):
    spark-submit --master yarn /data/jobs/gold_model.py --test     # first run: safe test folder
    spark-submit --master yarn /data/jobs/gold_model.py            # real run (Airflow uses this)

Decisions (same as the notebook):
  - natural keys: country_key = M49 code, item_key = FBS item code, date key = year
  - aggregates (survey regions, FBS aggregate areas) are removed from the facts into `rejects` (AGGREGATE_AREA)
    and stay flagged in dim_country
  - survey rows without an FBS item stay in fact_loss with item_key = -1 ("Unmapped")
  - fact_loss grain: country x commodity (cpc_code) x year x supply-chain stage
  - rule: every Silver row is in a fact table or in rejects
"""
import argparse
import glob
import os
import sys

if "/opt/spark/python" not in sys.path:                 # make pyspark importable without spark-submit
    sys.path.insert(0, "/opt/spark/python")
    _py4j = glob.glob("/opt/spark/python/lib/py4j-*-src.zip")
    if _py4j:
        sys.path.insert(0, _py4j[0])

from pyspark.sql import SparkSession, functions as F

SILVER = "/food_loss/silver"
GOLD_PATH = "/food_loss/gold"            # LOCATION used by the Hive tables
GOLD_DB = "food_loss_gold"
SQL_DIR = "/data/sql"                    # = volumes/data/sql on your machine
GOLD_REASONS = ["AGGREGATE_AREA", "UNMAPPED_ITEM"]
# Survey rows that are regions, not countries (Silver food_loss only flags World)
SURVEY_REGION_CODES = [1, 2, 11, 15, 21, 34, 35, 142, 143, 145, 150, 202, 419]
FACT_LOSS_KEY = ["country_key", "cpc_code", "year", "food_supply_stage"]
FACT_BALANCE_KEY = ["country_key", "item_key", "element_code", "year"]


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--test", action="store_true", help="write to /food_loss/gold_test instead of /food_loss/gold")
    return ap.parse_args()


# ---- helpers ----
def to_rejects(df, source, reason):
    """Rows that do not go into a fact table. Keeps the whole Silver row as JSON, so nothing is lost."""
    assert reason in GOLD_REASONS, f"unknown reason {reason}"
    return df.select(F.lit(source).alias("source"), F.lit(reason).alias("reason_code"),
                     F.to_json(F.struct(*df.columns)).alias("raw_json"), F.current_timestamp().alias("run_ts"))


def check_unique(df, cols, name):
    n, d = df.count(), df.select(*cols).distinct().count()
    print(f"{name}: rows = {n} | distinct keys = {d}")
    assert n == d, f"DUPLICATE KEYS in {name}"


def check_fk(fact, fkey, dim, dkey, name):
    """Referential integrity: every fact row must find its dimension row (FR-08)."""
    missing = fact.join(dim.select(F.col(dkey).alias("_k")).distinct(), F.col(fkey) == F.col("_k"), "left_anti").count()
    print(f"{name}: rows with no match in the dimension for {fkey} = {missing}")
    assert missing == 0, f"BROKEN KEY: {name}.{fkey}"


def write_parquet(df, path):
    df.write.mode("overwrite").parquet(path)
    print("written:", path)


# ---- dimensions ----
def build_dim_date(spark, loss, bal):
    yr = (loss.select("year").union(bal.select("year"))
              .agg(F.min("year").alias("lo"), F.max("year").alias("hi")).first())
    return (spark.range(yr["lo"], yr["hi"] + 1)
                 .select(F.col("id").cast("int").alias("year"))
                 .withColumn("decade", (F.floor(F.col("year") / 10) * 10).cast("int")))


def build_dim_country(loss, bal):
    # name: the FBS name when the country is in FBS, else the survey name (two survey names exist for 158 and 826)
    survey_c = loss.groupBy(F.col("m49_code").alias("country_key")).agg(F.min("country").alias("survey_name"))
    bal_c = (bal.groupBy(F.col("area_code_m49").alias("country_key"))
                .agg(F.min("area_code").alias("area_code"), F.min("area").alias("fbs_name"),
                     F.max(F.coalesce(F.col("is_aggregate"), F.lit(False))).alias("fbs_aggregate")))
    return (survey_c.join(bal_c, "country_key", "full_outer")
            .select("country_key", "area_code",
                    F.coalesce("fbs_name", "survey_name").alias("country_name"),
                    F.col("survey_name").isNotNull().alias("in_survey"),
                    F.col("fbs_name").isNotNull().alias("in_balance"),
                    (F.coalesce(F.col("fbs_aggregate"), F.lit(False))
                     | F.col("country_key").isin(SURVEY_REGION_CODES)).alias("is_aggregate")))


def build_dim_item(spark, bal):
    # one row per FBS item code (names repeat across codes, so the code is the key)
    dim_item = (bal.groupBy(F.col("item_code").alias("item_key")).agg(F.min("item").alias("item_name"))
                   .withColumn("is_group_total", F.col("item_key").cast("string").startswith("29")))
    unmapped = spark.createDataFrame([(-1, "Unmapped", False)], "item_key int, item_name string, is_group_total boolean")
    return dim_item.unionByName(unmapped)          # keeps survey rows without an FBS item in the fact with a valid key


# ---- facts ----
def build_fact_loss(loss_fact_src):
    return (loss_fact_src
        .withColumn("food_supply_stage", F.coalesce(F.col("food_supply_stage"), F.lit("Unknown")))
        .groupBy(F.col("m49_code").alias("country_key"), "cpc_code", "year", "food_supply_stage")
        .agg(F.min("item_key").alias("item_key"),                       # one item per cpc_code, so min is safe
             F.coalesce(F.min("map_commodity"), F.min("commodity")).alias("commodity"),
             F.count("*").alias("record_count"),
             F.avg("loss_percentage").alias("mean_loss"),
             F.expr("percentile(loss_percentage, 0.5)").alias("median_loss"),
             F.min("loss_percentage").alias("min_loss"),
             F.max("loss_percentage").alias("max_loss"),
             F.concat_ws("; ", F.collect_set("method_data_collection")).alias("methods"))
        .select("country_key", "item_key", "cpc_code", "commodity", "year", "food_supply_stage",
                "record_count", "mean_loss", "median_loss", "min_loss", "max_loss", "methods"))


def build_fact_balance(bal_fact_src):
    return (bal_fact_src.select(F.col("area_code_m49").alias("country_key"), F.col("item_code").alias("item_key"),
                                "element_code", "element", "unit", "year", "value"))


def build_loss_vs_balance(fact_loss, fact_balance):
    """FR-12: survey loss % next to FBS Losses (5123) / Production (5511) x 100, only where both exist."""
    survey = (fact_loss.filter(F.col("item_key") != -1)
        .groupBy("country_key", "item_key", "year")
        .agg((F.sum(F.col("mean_loss") * F.col("record_count")) / F.sum("record_count")).alias("survey_loss_pct"),
             F.sum("record_count").alias("survey_records")))
    fbs = (fact_balance.filter(F.col("element_code").isin(5123, 5511))
        .groupBy("country_key", "item_key", "year")
        .agg(F.sum(F.when(F.col("element_code") == 5123, F.col("value"))).alias("fbs_losses"),
             F.sum(F.when(F.col("element_code") == 5511, F.col("value"))).alias("fbs_production")))
    return (survey.join(fbs, ["country_key", "item_key", "year"], "inner")
        .filter(F.col("fbs_losses").isNotNull() & (F.col("fbs_production") > 0))
        .withColumn("fbs_loss_pct", F.col("fbs_losses") / F.col("fbs_production") * 100)
        .select("country_key", "item_key", "year", "survey_loss_pct", "survey_records",
                "fbs_losses", "fbs_production", "fbs_loss_pct"))


def write_hive_sql(spark, out, tables):
    """CREATE EXTERNAL TABLE statements built from the Parquet schemas just written."""
    def ddl(name):
        schema = spark.read.parquet(f"{out}/{name}").schema
        cols = ",\n  ".join(f"`{f.name}` {f.dataType.simpleString().upper()}" for f in schema.fields)
        return (f"CREATE EXTERNAL TABLE IF NOT EXISTS {GOLD_DB}.{name} (\n  {cols}\n)\n"
                f"STORED AS PARQUET\nLOCATION '{GOLD_PATH}/{name}'")
    statements = [f"CREATE DATABASE IF NOT EXISTS {GOLD_DB}"] + [ddl(t) for t in tables]
    os.makedirs(SQL_DIR, exist_ok=True)
    path = f"{SQL_DIR}/gold_tables.sql"
    with open(path, "w") as f:
        f.write(";\n\n".join(statements) + ";\n")
    print(f"written: {path} ({len(statements)} statements). Run it in beeline or CloudBeaver.")


def main():
    args = parse_args()
    out = "/food_loss/gold_test" if args.test else GOLD_PATH
    print(f"output folder: {out}")

    spark = (SparkSession.builder.appName("gold_model")
             .config("spark.sql.shuffle.partitions", "20")).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    loss = spark.read.parquet(f"{SILVER}/food_loss")
    bal = spark.read.parquet(f"{SILVER}/food_balance")
    cmap = spark.read.parquet(f"{SILVER}/commodity_map")
    loss_in, bal_in = loss.count(), bal.count()
    print(f"silver: food_loss = {loss_in} | food_balance = {bal_in} | commodity_map = {cmap.count()}")

    # dimensions
    dim_date = build_dim_date(spark, loss, bal)
    dim_country = build_dim_country(loss, bal)
    dim_item = build_dim_item(spark, bal)

    # survey rows get their FBS item (map has one row per cpc_code, so the row count must not change)
    loss_keyed = loss.join(
        cmap.select("cpc_code", F.col("fbs_item_code").cast("int").alias("item_key"),
                    F.col("commodity").alias("map_commodity")), "cpc_code", "left")
    assert loss_keyed.count() == loss_in, "the commodity map multiplied survey rows (more than one row per cpc_code)"
    loss_keyed = loss_keyed.withColumn("item_key", F.coalesce("item_key", F.lit(-1)))

    # aggregates leave the facts and go to rejects
    is_agg_loss = F.col("m49_code").isin(SURVEY_REGION_CODES)
    is_agg_bal = F.coalesce(F.col("is_aggregate"), F.lit(False))      # a null flag must not drop the row from both sides
    rejects = (to_rejects(loss.filter(is_agg_loss), "food_loss", "AGGREGATE_AREA")
               .unionByName(to_rejects(bal.filter(is_agg_bal), "food_balance", "AGGREGATE_AREA")))

    fact_loss = build_fact_loss(loss_keyed.filter(~is_agg_loss)).persist()
    fact_balance = build_fact_balance(bal.filter(~is_agg_bal)).persist()     # millions of rows: compute once
    loss_vs_balance = build_loss_vs_balance(fact_loss, fact_balance)

    # ---- integrity checks ----
    check_unique(dim_date, ["year"], "dim_date")
    check_unique(dim_country, ["country_key"], "dim_country")
    check_unique(dim_item, ["item_key"], "dim_item")
    check_unique(fact_loss, FACT_LOSS_KEY, "fact_loss")
    check_unique(fact_balance, FACT_BALANCE_KEY, "fact_balance")
    check_unique(loss_vs_balance, ["country_key", "item_key", "year"], "loss_vs_balance")
    for fact, name in [(fact_loss, "fact_loss"), (fact_balance, "fact_balance")]:
        check_fk(fact, "country_key", dim_country, "country_key", name)
        check_fk(fact, "item_key", dim_item, "item_key", name)
        check_fk(fact, "year", dim_date, "year", name)

    # row rule: every Silver row is in a fact table or in rejects (fact_loss is aggregated: add up its records)
    loss_fact = fact_loss.agg(F.sum("record_count")).first()[0] or 0
    loss_rej = rejects.filter(F.col("source") == "food_loss").count()
    print(f"food_loss: silver = {loss_in} | in fact = {loss_fact} | rejected = {loss_rej}")
    assert loss_in == loss_fact + loss_rej, "LOSS ROW COUNT MISMATCH"
    bal_fact = fact_balance.count()
    bal_rej = rejects.filter(F.col("source") == "food_balance").count()
    print(f"food_balance: silver = {bal_in} | in fact = {bal_fact} | rejected = {bal_rej}")
    assert bal_in == bal_fact + bal_rej, "BALANCE ROW COUNT MISMATCH"
    print("row rules OK")
    rejects.groupBy("source", "reason_code").count().show()

    # ---- write ----
    tables = [("dim_date", dim_date), ("dim_country", dim_country), ("dim_item", dim_item),
              ("fact_food_loss", fact_loss), ("fact_food_balance", fact_balance),
              ("rejects", rejects), ("loss_vs_balance", loss_vs_balance)]
    for name, df in tables:
        write_parquet(df, f"{out}/{name}")

    metrics = [(f"rows_{name}", float(spark.read.parquet(f"{out}/{name}").count())) for name, _ in tables]
    metrics += [("silver_food_loss", float(loss_in)), ("fact_loss_records", float(loss_fact)), ("rejected_food_loss", float(loss_rej)),
                ("silver_food_balance", float(bal_in)), ("fact_balance_rows", float(bal_fact)), ("rejected_food_balance", float(bal_rej))]
    report = spark.createDataFrame([("gold", k, v) for k, v in metrics], ["source", "metric", "value"]) \
                  .withColumn("run_ts", F.current_timestamp())
    write_parquet(report, f"{out}/_quality/gold")
    write_hive_sql(spark, out, [name for name, _ in tables])

    fact_loss.unpersist()
    fact_balance.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
