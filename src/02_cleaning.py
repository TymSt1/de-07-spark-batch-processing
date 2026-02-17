"""
02_cleaning.py — Clean NYC Taxi data and write to processed Parquet.

What you'll learn:
- Filtering bad records with Spark conditions
- Handling nulls (drop vs fill)
- Removing outliers with reasonable business rules
- Writing clean Parquet with partitioning
- Before/after quality comparison
"""

from functools import reduce
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, count, when, lit, round, year, month,
    min, max, avg, unix_timestamp
)

# =============================================================================
# 1. Create SparkSession
# =============================================================================

spark = (
    SparkSession.builder
    .appName("02_cleaning")
    .master("spark://spark-master:7077")
    .config("spark.executor.memory", "1g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

print("=" * 70)
print("02_cleaning — Data Cleaning Pipeline")
print("=" * 70)

# =============================================================================
# 2. Load Data (same per-file normalization as 01_exploration)
# =============================================================================

DATA_PATH = "/opt/spark/data/raw/"
OUTPUT_PATH = "/opt/spark/data/processed/cleaned_taxi/"

TARGET_COLUMNS = [
    ("vendorid", "long"),
    ("tpep_pickup_datetime", "timestamp_ntz"),
    ("tpep_dropoff_datetime", "timestamp_ntz"),
    ("passenger_count", "double"),
    ("trip_distance", "double"),
    ("ratecodeid", "double"),
    ("store_and_fwd_flag", "string"),
    ("pulocationid", "long"),
    ("dolocationid", "long"),
    ("payment_type", "long"),
    ("fare_amount", "double"),
    ("extra", "double"),
    ("mta_tax", "double"),
    ("tip_amount", "double"),
    ("tolls_amount", "double"),
    ("improvement_surcharge", "double"),
    ("total_amount", "double"),
    ("congestion_surcharge", "double"),
    ("airport_fee", "double"),
]


def read_and_normalize(spark, path):
    raw = spark.read.parquet(path)
    raw = raw.toDF(*[c.lower() for c in raw.columns])
    for col_name, col_type in TARGET_COLUMNS:
        raw = raw.withColumn(col_name, col(col_name).cast(col_type))
    return raw.select([col_name for col_name, _ in TARGET_COLUMNS])


files = sorted(
    [f for f in spark.sparkContext._jvm.java.io.File(DATA_PATH).listFiles()
     if f.getName().endswith(".parquet")],
    key=lambda f: f.getName()
)

dfs = []
for f in files:
    print(f"  Reading: {f.getName()}")
    dfs.append(read_and_normalize(spark, DATA_PATH + f.getName()))

raw_df = reduce(DataFrame.unionAll, dfs)
raw_df.cache()
raw_count = raw_df.count()

print(f"\n  Raw rows loaded: {raw_count:,}")

# =============================================================================
# 3. Define Cleaning Rules (business logic)
# =============================================================================
#
# Each rule targets a specific data quality issue found in exploration.
# We apply them as filters — rows that fail ANY rule are dropped.
# =============================================================================

print(f"\n{'=' * 70}")
print("APPLYING CLEANING RULES")
print("=" * 70)

# Track each rule's impact
def count_failing(df, condition, rule_name):
    failing = df.where(condition).count()
    pct = (failing / raw_count) * 100
    print(f"  {rule_name:<40} {failing:>10,} rows ({pct:.2f}%)")
    return condition

# Rule 1: Date range — keep only Jan-Mar 2023 pickups
bad_dates = (
    (col("tpep_pickup_datetime") < lit("2023-01-01")) |
    (col("tpep_pickup_datetime") >= lit("2023-04-01"))
)
count_failing(raw_df, bad_dates, "Outside Jan-Mar 2023")

# Rule 2: Dropoff must be after pickup
bad_dropoff = col("tpep_dropoff_datetime") <= col("tpep_pickup_datetime")
count_failing(raw_df, bad_dropoff, "Dropoff <= pickup time")

# Rule 3: Passenger count must be 1-6
bad_passengers = (
    col("passenger_count").isNull() |
    (col("passenger_count") < 1) |
    (col("passenger_count") > 6)
)
count_failing(raw_df, bad_passengers, "Invalid passenger count (null/0/>6)")

# Rule 4: Trip distance must be positive and reasonable (< 200 miles)
bad_distance = (
    (col("trip_distance") <= 0) |
    (col("trip_distance") > 200)
)
count_failing(raw_df, bad_distance, "Invalid distance (<=0 or >200mi)")

# Rule 5: Fare must be non-negative and reasonable (< $1000)
bad_fare = (
    (col("fare_amount") < 0) |
    (col("fare_amount") > 1000)
)
count_failing(raw_df, bad_fare, "Invalid fare (<0 or >$1000)")

# Rule 6: Total amount must be positive
bad_total = col("total_amount") <= 0
count_failing(raw_df, bad_total, "Total amount <= 0")

# Rule 7: Valid payment type (1-6)
bad_payment = (
    col("payment_type").isNull() |
    (col("payment_type") < 1) |
    (col("payment_type") > 6)
)
count_failing(raw_df, bad_payment, "Invalid payment type")

# Rule 8: Valid vendor ID (1 or 2)
bad_vendor = ~col("vendorid").isin(1, 2)
count_failing(raw_df, bad_vendor, "Invalid vendor ID")

# =============================================================================
# 4. Apply All Rules
# =============================================================================

clean_df = raw_df.where(
    ~bad_dates &
    ~bad_dropoff &
    ~bad_passengers &
    ~bad_distance &
    ~bad_fare &
    ~bad_total &
    ~bad_payment &
    ~bad_vendor
)

# Fill remaining nulls in monetary columns with 0
monetary_cols = [
    "congestion_surcharge", "airport_fee", "extra",
    "mta_tax", "improvement_surcharge"
]
for c in monetary_cols:
    clean_df = clean_df.fillna({c: 0.0})

clean_df.cache()
clean_count = clean_df.count()
dropped = raw_count - clean_count
dropped_pct = (dropped / raw_count) * 100

print(f"\n{'=' * 70}")
print("CLEANING SUMMARY")
print("=" * 70)
print(f"  Raw rows:     {raw_count:>12,}")
print(f"  Clean rows:   {clean_count:>12,}")
print(f"  Dropped:      {dropped:>12,} ({dropped_pct:.2f}%)")

# =============================================================================
# 5. Before / After Comparison
# =============================================================================

print(f"\n{'=' * 70}")
print("BEFORE / AFTER — KEY METRICS")
print("=" * 70)

def summary_stats(df, label):
    stats = df.agg(
        round(avg("trip_distance"), 2).alias("avg_dist"),
        round(avg("fare_amount"), 2).alias("avg_fare"),
        round(avg("tip_amount"), 2).alias("avg_tip"),
        round(avg("total_amount"), 2).alias("avg_total"),
        round(avg("passenger_count"), 2).alias("avg_pax"),
        min("tpep_pickup_datetime").alias("min_date"),
        max("tpep_pickup_datetime").alias("max_date"),
    ).collect()[0]
    print(f"\n  [{label}]")
    print(f"    Avg distance:    {stats['avg_dist']} mi")
    print(f"    Avg fare:       ${stats['avg_fare']}")
    print(f"    Avg tip:        ${stats['avg_tip']}")
    print(f"    Avg total:      ${stats['avg_total']}")
    print(f"    Avg passengers:  {stats['avg_pax']}")
    print(f"    Date range:      {stats['min_date']}  →  {stats['max_date']}")

summary_stats(raw_df, "BEFORE")
summary_stats(clean_df, "AFTER")

# =============================================================================
# 6. Add Derived Columns Useful for Downstream
# =============================================================================

print(f"\n{'=' * 70}")
print("ADDING DERIVED COLUMNS")
print("=" * 70)

clean_df = clean_df.withColumn("pickup_year", year("tpep_pickup_datetime"))
clean_df = clean_df.withColumn("pickup_month", month("tpep_pickup_datetime"))

# Trip duration in minutes
from pyspark.sql.functions import unix_timestamp

clean_df = clean_df.withColumn(
    "trip_duration_min",
    round(
        (unix_timestamp("tpep_dropoff_datetime") -
         unix_timestamp("tpep_pickup_datetime")) / 60.0,
        2
    )
)

print("  Added: pickup_year, pickup_month, trip_duration_min")
print(f"  Final column count: {len(clean_df.columns)}")

# =============================================================================
# 7. Write Cleaned Data as Partitioned Parquet
# =============================================================================

print(f"\n{'=' * 70}")
print("WRITING CLEANED PARQUET")
print("=" * 70)

clean_df.write \
    .mode("overwrite") \
    .partitionBy("pickup_year", "pickup_month") \
    .parquet(OUTPUT_PATH)

print(f"  Written to: {OUTPUT_PATH}")
print(f"  Partitioned by: pickup_year / pickup_month")

# Verify what was written
verify_df = spark.read.parquet(OUTPUT_PATH)
print(f"  Verification read: {verify_df.count():,} rows, {len(verify_df.columns)} columns")

# =============================================================================
# Done
# =============================================================================

raw_df.unpersist()
clean_df.unpersist()

print(f"\n{'=' * 70}")
print("CLEANING COMPLETE")
print("=" * 70)
print("Next: 03_transformations.py — Feature engineering & aggregations")
print("=" * 70)

spark.stop()