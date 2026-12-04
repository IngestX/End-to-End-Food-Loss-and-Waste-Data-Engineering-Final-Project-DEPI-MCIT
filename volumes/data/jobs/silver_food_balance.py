#!/usr/bin/env python3
"""
Silver 1: Food Balance Sheets PySpark Job
Location: volumes/data/jobs/silver_food_balance.py
Run command:
    spark-submit --master yarn volumes/data/jobs/silver_food_balance.py
"""

import glob
import sys

# Ensure Spark Python paths are available if invoked directly
if "/opt/spark/python" not in sys.path:
    sys.path.insert(0, "/opt/spark/python")
    py4j_zips = glob.glob("/opt/spark/python/lib/py4j-*-src.zip")
    if py4j_zips:
        sys.path.insert(0, py4j_zips[0])

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

# ---- SETUP (shared) ----
spark = (
    SparkSession.builder
    .appName("silver_food_balance")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

SOURCE = "food_balance"
TEST = False  # False in final production script -> writes to /food_loss/silver
OUT = "/food_loss/silver_test" if TEST else "/food_loss/silver"
REASONS = [
    "MISSING_KEY",
    "BAD_M49",
    "BAD_YEAR",
    "NULL_VALUE",
    "OUT_OF_RANGE",
    "DUPLICATE",
    "UNMAPPED_ITEM",
]


# ---- HELPERS (shared) ----
def read_bronze(name):
    """Read /food_loss/bronze/<name>. Every column is a string and empty cells are "" (not null).
    Adds _raw = the original row as JSON, needed for the quarantine table."""
    raw = spark.read.parquet(f"/food_loss/bronze/{name}")
    df = spark.read.json(raw.select("raw_json").rdd.map(lambda r: r[0]))
    return df.withColumn("_raw", F.to_json(F.struct(*df.columns)))


def split_good_bad(df, source):
    """df must have a reason_code column: null = good row, a value from REASONS = rejected row."""
    bad_codes = [
        r[0]
        for r in df.filter("reason_code is not null")
        .select("reason_code")
        .distinct()
        .collect()
    ]
    assert set(bad_codes) <= set(REASONS), (
        f"unknown reason codes: {set(bad_codes) - set(REASONS)}"
    )
    good = df.filter(F.col("reason_code").isNull()).drop("reason_code", "_raw")
    bad = df.filter(F.col("reason_code").isNotNull()).select(
        F.lit(source).alias("source"),
        "reason_code",
        F.col("_raw").alias("raw_json"),
        F.current_timestamp().alias("run_ts"),
    )
    return good, bad


def check_counts(expected_in, good, bad):
    """Row rule (NFR-03): rows in = Silver rows + quarantine rows."""
    g, b = good.count(), bad.count()
    print(
        f"in = {expected_in} | silver = {g} | quarantine = {b} | silver + quarantine = {g + b}"
    )
    assert expected_in == g + b, (
        "ROW COUNT MISMATCH: a join or unpivot changed the number of rows"
    )
    print("row rule OK")


def write_parquet(df, path):
    df.write.mode("overwrite").parquet(path)
    print("written:", path)


def main():
    # Q1: Load Bronze and split by _source_file
    bal = read_bronze("food_balance")
    bal.groupBy("_source_file").count().show(truncate=False)

    year_cols = [f"Y{y}" for y in range(2010, 2024)]
    main_cols = [
        "Area Code",
        "Area Code (M49)",
        "Area",
        "Item Code",
        "Item Code (FBS)",
        "Item",
        "Element Code",
        "Element",
        "Unit",
    ] + year_cols

    df_main = bal.filter(
        F.col("_source_file") == "FoodBalanceSheets_E_All_Data_NOFLAG.csv"
    ).select(*[F.col(f"`{c}`") for c in main_cols], "_source_file", "_raw")

    df_areas = bal.filter(
        F.col("_source_file") == "FoodBalanceSheets_E_AreaCodes.csv"
    ).select(F.col("`Area Code`"), F.col("`M49 Code`"), F.col("`Area`"))

    df_elements = bal.filter(
        F.col("_source_file") == "FoodBalanceSheets_E_Elements.csv"
    ).select(F.col("`Element Code`"), F.col("`Element`"))

    main_count = df_main.count()
    EXPECTED_IN = main_count * len(year_cols)

    # Q3: Clean leading apostrophes on M49 and cast key codes to int
    df_typed = (
        df_main.withColumn("area_code", F.trim(F.col("`Area Code`")).cast("int"))
        .withColumn(
            "area_code_m49",
            F.regexp_replace(F.trim(F.col("`Area Code (M49)`")), "^'+", "").cast(
                "int"
            ),
        )
        .withColumn("item_code", F.trim(F.col("`Item Code`")).cast("int"))
        .withColumn("element_code", F.trim(F.col("`Element Code`")).cast("int"))
    )

    # Q4 & Q5: Unpivot Y2010..Y2023 into (year, value) and convert empty strings "" to null double
    stack_pairs = ", ".join([f"{y}, `Y{y}`" for y in range(2010, 2024)])
    stack_expr = f"stack({len(year_cols)}, {stack_pairs}) as (year, raw_value)"

    df_unpivoted = (
        df_typed.select(
            "area_code",
            "area_code_m49",
            F.trim(F.col("`Area`")).alias("area"),
            "item_code",
            F.trim(F.col("`Item`")).alias("item"),
            "element_code",
            F.trim(F.col("`Element`")).alias("element"),
            F.trim(F.col("`Unit`")).alias("unit"),
            "_raw",
            F.expr(stack_expr),
        )
        .withColumn("year", F.col("year").cast("int"))
        .withColumn(
            "value",
            F.when(
                F.trim(F.col("raw_value")) != "",
                F.trim(F.col("raw_value")).cast("double"),
            ),
        )
    )

    # Q6: Deduplicate lookups (AreaCodes has 426 rows for 213 distinct areas) and left-join
    areas_lkp = df_areas.select(
        F.trim(F.col("`Area Code`")).cast("int").alias("lkp_area_code"),
        F.regexp_replace(F.trim(F.col("`M49 Code`")), "^'+", "")
        .cast("int")
        .alias("lkp_m49"),
        F.trim(F.col("`Area`")).alias("lkp_area"),
    ).dropDuplicates(["lkp_area_code"])

    elements_lkp = df_elements.select(
        F.trim(F.col("`Element Code`")).cast("int").alias("lkp_element_code"),
        F.trim(F.col("`Element`")).alias("lkp_element"),
    ).dropDuplicates(["lkp_element_code"])

    df_joined = df_unpivoted.join(
        areas_lkp, F.col("area_code") == F.col("lkp_area_code"), "left"
    ).join(
        elements_lkp, F.col("element_code") == F.col("lkp_element_code"), "left"
    )

    # Q7: Flag aggregate areas (Area Code >= 5000 or China == 351)
    df_flagged = df_joined.withColumn(
        "is_aggregate",
        (F.col("area_code") >= 5000) | (F.col("area_code") == 351),
    )

    # Q8: Check duplicates on (area_code, item_code, element_code, year)
    key_win = Window.partitionBy(
        "area_code", "item_code", "element_code", "year"
    ).orderBy(F.col("_raw"))
    df_dedup_checked = df_flagged.withColumn("_rn", F.row_number().over(key_win))

    # Q9: Build df_checked with snake_case columns and reason_code priority chain
    missing_key_cond = (
        F.col("area_code").isNull()
        | F.col("item_code").isNull()
        | F.col("element_code").isNull()
        | F.col("year").isNull()
        | (F.col("area") == "")
        | (F.col("item") == "")
        | (F.col("element") == "")
        | F.col("lkp_area_code").isNull()
        | F.col("lkp_element_code").isNull()
    )
    bad_m49_cond = F.col("area_code_m49").isNull() | (F.col("area_code_m49") <= 0)
    bad_year_cond = (F.col("year") < 2010) | (F.col("year") > 2023)
    null_val_cond = F.col("value").isNull() | F.isnan(F.col("value"))
    dup_cond = F.col("_rn") > 1

    df_checked = df_dedup_checked.withColumn(
        "reason_code",
        F.when(missing_key_cond, F.lit("MISSING_KEY"))
        .when(bad_m49_cond, F.lit("BAD_M49"))
        .when(bad_year_cond, F.lit("BAD_YEAR"))
        .when(null_val_cond, F.lit("NULL_VALUE"))
        .when(dup_cond, F.lit("DUPLICATE"))
        .otherwise(F.lit(None).cast("string")),
    ).select(
        "area_code",
        "area_code_m49",
        "area",
        "item_code",
        "item",
        "element_code",
        "element",
        "unit",
        "year",
        "value",
        "is_aggregate",
        "_raw",
        "reason_code",
    )

    # ---- FINAL CELL (shared) ----
    good, bad = split_good_bad(df_checked, SOURCE)
    check_counts(EXPECTED_IN, good, bad)
    bad.groupBy("reason_code").count().show()
    good.printSchema()
    write_parquet(good, f"{OUT}/{SOURCE}")
    write_parquet(bad, f"{OUT}/quarantine/{SOURCE}")

    spark.stop()


if __name__ == "__main__":
    main()