"""Silver 2: commodity mapping (survey CPC codes -> FBS items).
Run: spark-submit --master yarn /data/jobs/silver_commodity_map.py [--test]
Reads /food_loss/bronze/{food_loss,food_balance} and /data/mapping/commodity_map.csv
Writes /food_loss/silver/commodity_map and /food_loss/silver/quarantine/commodity_map."""
import sys, glob
sys.path.insert(0, "/opt/spark/python")
sys.path.insert(0, glob.glob("/opt/spark/python/lib/py4j-*-src.zip")[0])
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("commodity_mapping").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

SOURCE = "commodity_map"   # name of the Silver table / quarantine folder
TEST = "--test" in sys.argv   # run with --test first: writes to /food_loss/silver_test (safe)
OUT = "/food_loss/silver_test" if TEST else "/food_loss/silver"
REASONS = ["MISSING_KEY", "BAD_M49", "BAD_YEAR", "NULL_VALUE", "OUT_OF_RANGE", "DUPLICATE", "UNMAPPED_ITEM"]

def read_bronze(name):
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

def write_parquet(df, path):
    df.write.mode("overwrite").parquet(path)
    print("written:", path)

fl = read_bronze("food_loss")
fl = fl.withColumn("cpc_code", F.trim("cpc_code")).withColumn("commodity", F.trim("commodity"))
print("survey rows:", fl.count())

pairs = fl.select("cpc_code", "commodity").distinct()
print("distinct (cpc_code, commodity) pairs:", pairs.count())
print("distinct cpc_code:", fl.select("cpc_code").distinct().count())
print("distinct commodity text:", fl.select("commodity").distinct().count())

print("\ncodes with more than one name:")
(pairs.groupBy("cpc_code").agg(F.count("*").alias("n_names"), F.collect_list("commodity").alias("names"))
      .filter("n_names > 1").orderBy("cpc_code").show(20, truncate=False))

print("names with more than one code:")
pairs.groupBy("commodity").agg(F.count("*").alias("n_codes")).filter("n_codes > 1").show()

print("empty cpc_code / commodity:", fl.filter("cpc_code = ''").count(), fl.filter("commodity = ''").count())

fb = read_bronze("food_balance")
items = (fb.select(F.trim(F.col("`Item Code`")).alias("item_code"),
                   F.trim(F.col("`Item Code (FBS)`")).alias("item_code_fbs"),
                   F.trim(F.col("Item")).alias("item"))
           .distinct()
           .withColumn("is_group_total", F.col("item_code").startswith("29")))
print("distinct FBS items:", items.count())
print("group totals (code starts with 29):", items.filter("is_group_total").count())
print("real commodities:", items.filter(~F.col("is_group_total")).count())

print("\nnames that appear with more than one code:")
items.groupBy("item").agg(F.count("*").alias("n"), F.collect_list("item_code").alias("codes")).filter("n > 1").show(truncate=False)

def norm_name(c):
    """lower case, strip html tags and (brackets), trim, remove 'and products'."""
    x = F.regexp_replace(c, "<[^>]+>", "")
    x = F.regexp_replace(F.lower(x), r"\([^)]*\)", "")
    x = F.regexp_replace(F.trim(x), r"\s+and products\s*$", "")
    return F.trim(F.regexp_replace(x, r"\s+", " "))

# only real commodities on the FBS side (no group totals starting with 29)
fbs_cand = (items.filter(~F.col("is_group_total"))
                 .select("item_code", "item", norm_name(F.col("item")).alias("name_norm")))
dups = fbs_cand.groupBy("name_norm").count().filter("count > 1").count()
print("normalised FBS names used by more than one item:", dups)
assert dups == 0, "a join on name would multiply rows"

survey = pairs.select("cpc_code", "commodity", norm_name(F.col("commodity")).alias("name_norm"))
auto = (survey.join(fbs_cand.select(F.col("item_code").alias("fbs_item_code"),
                                    F.col("item").alias("fbs_item"), "name_norm"), "name_norm", "left"))
assert auto.count() == survey.count(), "join multiplied rows"

exact = (auto.filter(F.col("fbs_item_code").isNotNull())
             .select("cpc_code", "fbs_item_code", "fbs_item")
             .withColumn("match_type", F.lit("exact")))
print("pairs in survey:", survey.count(), "| exact matches:", exact.count(),
      "| distinct codes matched:", exact.select("cpc_code").distinct().count())
exact.orderBy("cpc_code").show(40, truncate=False)

import csv
from collections import Counter

MAP_PATH = "/data/mapping/commodity_map.csv"   # inside the containers /data is volumes/data

# what is still open after Q4?
unmatched = pairs.join(exact.select("cpc_code"), "cpc_code", "left_anti")
print("pairs without an exact match:", unmatched.count())

with open(MAP_PATH, encoding="utf-8-sig", newline="") as f:      # utf-8-sig: Excel may add a BOM
    man_rows = [{k.strip(): (v or "").strip() for k, v in r.items()} for r in csv.DictReader(f)]   # all text, "" stays ""
assert {"cpc_code", "fbs_item_code", "fbs_item", "match_type"} <= set(man_rows[0].keys())
print(dict(Counter(r["match_type"] for r in man_rows)))

# checks: a manual code must be a real FBS item (and not a 29xx group total)
valid = {r["item_code"]: r["item"] for r in fbs_cand.collect()}
m = [r for r in man_rows if r["match_type"] == "manual"]
bad = [r for r in m if r["fbs_item_code"] not in valid]
assert not bad, f"manual codes not in the FBS list: {[(r['cpc_code'], r['fbs_item_code']) for r in bad]}"
assert all(valid[r["fbs_item_code"]] == r["fbs_item"] for r in m), "fbs_item name does not match the code"
assert not any(r["fbs_item_code"].startswith("29") for r in m)

# the CSV must cover every survey commodity once, and agree with the automatic matches
assert {r["cpc_code"] for r in man_rows} == {r[0] for r in pairs.select("cpc_code").distinct().collect()}
ex = {r["cpc_code"]: r["fbs_item_code"] for r in man_rows if r["match_type"] == "exact"}
ex_auto = {r["cpc_code"]: r["fbs_item_code"] for r in exact.collect()}
assert ex == ex_auto, "CSV exact rows differ from the automatic matches"

manual = spark.createDataFrame(
    [(r["cpc_code"], r["fbs_item_code"], r["fbs_item"], r["match_type"]) for r in m],
    "cpc_code string, fbs_item_code string, fbs_item string, match_type string")
left_on_purpose = [r for r in man_rows if r["match_type"] == "none"]
print("manual matches:", manual.count(), "| left unmapped on purpose:", len(left_on_purpose))
for r in left_on_purpose:
    print(r["cpc_code"], "|", r["commodity"], "|", r.get("note", ""))

cols = ["cpc_code", "fbs_item_code", "fbs_item", "match_type"]
map_all = exact.select(*cols).unionByName(manual.select(*cols))

per_code = (map_all.groupBy("cpc_code")
                   .agg(F.countDistinct("fbs_item_code").alias("n_items"),
                        F.first("fbs_item_code").alias("fbs_item_code"),
                        F.first("fbs_item").alias("fbs_item"),
                        F.first("match_type").alias("match_type")))
print("codes with more than one FBS item:")
per_code.filter("n_items > 1").show(truncate=False)
print("mapped codes:", per_code.count(), "| rule broken by:", per_code.filter("n_items > 1").count())

# the 11 codes with two names: both names always point to the same FBS item, so cpc_code alone is the key

rows_map = fl.select("cpc_code", "commodity").join(per_code.select("cpc_code", "fbs_item_code", "fbs_item"), "cpc_code", "left")
assert rows_map.count() == fl.count(), "join multiplied survey rows"

total = fl.count()
unm = rows_map.filter(F.col("fbs_item_code").isNull())
print("survey rows:", total, "| rows without FBS item:", unm.count())
(unm.groupBy("cpc_code", "commodity").count().orderBy(F.desc("count")).show(40, truncate=60))

comparable = total - unm.count()
print(f"rows that can be compared with FBS: {comparable} of {total} = {100 * comparable / total:.2f}%")
print("rows per FBS item (top 15):")
rows_map.groupBy("fbs_item").count().orderBy(F.desc("count")).show(15, truncate=False)

# one clean name per code: strip html, trim, then take the most frequent spelling
fl_k = fl.withColumn("commodity_clean", F.trim(F.regexp_replace(F.regexp_replace("commodity", "<[^>]+>", ""), r"\s+", " ")))
from pyspark.sql import Window
cnt = fl_k.groupBy("cpc_code", "commodity_clean").count()
w = Window.partitionBy("cpc_code").orderBy(F.desc("count"), F.asc("commodity_clean"))
canon = (cnt.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
            .select("cpc_code", F.col("commodity_clean").alias("commodity")))
names = fl.groupBy("cpc_code").agg(F.collect_set("commodity").alias("names_seen"))

df_checked = (canon.join(names, "cpc_code")
    .join(per_code, "cpc_code", "left")
    .withColumn("match_type", F.coalesce("match_type", F.lit("none")))
    .withColumn("_raw", F.to_json(F.struct("cpc_code", "commodity", "names_seen")))
    .withColumn("reason_code",
        F.when(F.col("cpc_code").isNull() | (F.col("cpc_code") == ""), "MISSING_KEY")
         .when(F.col("n_items") > 1, "DUPLICATE")
         .when(F.col("fbs_item_code").isNull(), "UNMAPPED_ITEM"))
    .select("cpc_code", "commodity", "fbs_item_code", "fbs_item", "match_type", "_raw", "reason_code"))

print("rows:", df_checked.count(), "| distinct cpc_code:", df_checked.select("cpc_code").distinct().count())
df_checked.groupBy("match_type", "reason_code").count().show()
df_checked.drop("_raw").orderBy("cpc_code").show(8, truncate=50)

EXPECTED_IN = fl.select("cpc_code").distinct().count()   # one row per survey cpc_code
print(EXPECTED_IN)

good, bad = split_good_bad(df_checked, SOURCE)
check_counts(EXPECTED_IN, good, bad)
bad.groupBy("reason_code").count().show()
good.printSchema()
write_parquet(good, f"{OUT}/{SOURCE}")
write_parquet(bad, f"{OUT}/quarantine/{SOURCE}")
