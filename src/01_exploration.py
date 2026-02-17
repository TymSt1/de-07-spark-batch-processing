"""
01_exploration.py — Load NYC Taxi data and explore its structure.

What you'll learn:
- Creating a SparkSession and connecting to the cluster
- Reading Parquet files with inconsistent schemas (real-world problem!)
- Inspecting schema, row counts, and basic statistics
- Understanding partitions and data distribution
"""

from functools import reduce
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, count, min, max, avg, round, year, month

# =============================================================================
# 1. Create SparkSession
# =============================================================================

spark = (
    SparkSession.builder
    .appName("01_exploration")
    .master("spark://spark-master:7077")
    .config("spark.executor.memory", "1g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

print("=" * 70)
print("Spark session created successfully!")
print(f"Spark version: {spark.version}")
print(f"App ID: {spark.sparkContext.applicationId}")
print("=" * 70)

# =============================================================================
# 2. Load Data — Read each file individually to handle schema drift
# =============================================================================
#
# NYC TLC changes column types across months:
#   - Jan 2023: VendorID=BIGINT, passenger_count=DOUBLE, RatecodeID=DOUBLE
#   - Feb/Mar 2023: VendorID=INT, passenger_count=BIGINT, RatecodeID=BIGINT
#   - Column name case differs: "Airport_fee" vs "airport_fee"
#
# This is a common real-world problem. The solution: read each file
# separately, cast all columns to a unified schema, then union.
# =============================================================================

DATA_PATH = "/opt/spark/data/raw/"

# Target columns — all will be cast to these types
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
    """Read a single parquet file and cast all columns to target types."""
    raw = spark.read.parquet(path)
    # Lowercase all column names to handle case differences (Airport_fee vs airport_fee)
    raw = raw.toDF(*[c.lower() for c in raw.columns])
    for col_name, col_type in TARGET_COLUMNS:
        raw = raw.withColumn(col_name, col(col_name).cast(col_type))
    return raw.select([col_name for col_name, _ in TARGET_COLUMNS])


# Discover and read all parquet files
files = sorted(
    [f for f in spark.sparkContext._jvm.java.io.File(DATA_PATH).listFiles()
     if f.getName().endswith(".parquet")],
    key=lambda f: f.getName()
)

dfs = []
for f in files:
    file_path = DATA_PATH + f.getName()
    print(f"  Reading: {f.getName()}")
    dfs.append(read_and_normalize(spark, file_path))

df = reduce(DataFrame.unionAll, dfs)

print(f"\n{'=' * 70}")
print("DATA LOADED")
print(f"{'=' * 70}")
print(f"Total rows:       {df.count():,}")
print(f"Total columns:    {len(df.columns)}")
print(f"Partitions:       {df.rdd.getNumPartitions()}")

# =============================================================================
# 3. Schema Inspection
# =============================================================================

print(f"\n{'=' * 70}")
print("SCHEMA")
print(f"{'=' * 70}")
df.printSchema()

# =============================================================================
# 4. Sample Data
# =============================================================================

print(f"\n{'=' * 70}")
print("SAMPLE DATA (first 5 rows)")
print(f"{'=' * 70}")
df.show(5, truncate=False)

# =============================================================================
# 5. Basic Statistics
# =============================================================================

print(f"\n{'=' * 70}")
print("NUMERIC COLUMN STATISTICS")
print(f"{'=' * 70}")

numeric_cols = ["trip_distance", "fare_amount", "tip_amount", "total_amount", "passenger_count"]
df.select(numeric_cols).describe().show()

# =============================================================================
# 6. Null Analysis
# =============================================================================

print(f"\n{'=' * 70}")
print("NULL COUNTS PER COLUMN")
print(f"{'=' * 70}")

total_rows = df.count()
for col_name in df.columns:
    null_count = df.where(col(col_name).isNull()).count()
    null_pct = (null_count / total_rows) * 100
    if null_count > 0:
        print(f"  {col_name:<30} {null_count:>10,} nulls ({null_pct:.1f}%)")

# =============================================================================
# 7. Date Range & Distribution
# =============================================================================

print(f"\n{'=' * 70}")
print("DATE RANGE")
print(f"{'=' * 70}")

date_stats = df.select(
    min("tpep_pickup_datetime").alias("earliest_pickup"),
    max("tpep_pickup_datetime").alias("latest_pickup"),
    min("tpep_dropoff_datetime").alias("earliest_dropoff"),
    max("tpep_dropoff_datetime").alias("latest_dropoff"),
).collect()[0]

print(f"  Earliest pickup:  {date_stats['earliest_pickup']}")
print(f"  Latest pickup:    {date_stats['latest_pickup']}")
print(f"  Earliest dropoff: {date_stats['earliest_dropoff']}")
print(f"  Latest dropoff:   {date_stats['latest_dropoff']}")

# Monthly distribution
print(f"\n{'=' * 70}")
print("ROWS PER MONTH")
print(f"{'=' * 70}")

df.groupBy(
    year("tpep_pickup_datetime").alias("year"),
    month("tpep_pickup_datetime").alias("month"),
).agg(
    count("*").alias("trip_count")
).orderBy("year", "month").show(20)

# =============================================================================
# 8. Categorical Columns — Value Distribution
# =============================================================================

print(f"\n{'=' * 70}")
print("PAYMENT TYPE DISTRIBUTION")
print(f"{'=' * 70}")
# 1=Credit card, 2=Cash, 3=No charge, 4=Dispute, 5=Unknown, 6=Voided
df.groupBy("payment_type").agg(
    count("*").alias("count"),
    round(avg("total_amount"), 2).alias("avg_total"),
    round(avg("tip_amount"), 2).alias("avg_tip"),
).orderBy("payment_type").show()

print(f"\n{'=' * 70}")
print("VENDOR ID DISTRIBUTION")
print(f"{'=' * 70}")
df.groupBy("vendorid").agg(
    count("*").alias("count")
).orderBy("vendorid").show()

print(f"\n{'=' * 70}")
print("PASSENGER COUNT DISTRIBUTION")
print(f"{'=' * 70}")
df.groupBy("passenger_count").agg(
    count("*").alias("count")
).orderBy(col("count").desc()).show(10)

# =============================================================================
# 9. Data Quality Red Flags
# =============================================================================

print(f"\n{'=' * 70}")
print("DATA QUALITY RED FLAGS")
print(f"{'=' * 70}")

negative_fares = df.where(col("fare_amount") < 0).count()
zero_distance = df.where(col("trip_distance") == 0).count()
zero_passengers = df.where(col("passenger_count") == 0).count()
extreme_fares = df.where(col("fare_amount") > 500).count()
extreme_distance = df.where(col("trip_distance") > 100).count()

print(f"  Negative fares:       {negative_fares:>10,}")
print(f"  Zero distance trips:  {zero_distance:>10,}")
print(f"  Zero passengers:      {zero_passengers:>10,}")
print(f"  Fares > $500:         {extreme_fares:>10,}")
print(f"  Distance > 100 mi:    {extreme_distance:>10,}")

# =============================================================================
# Done
# =============================================================================

print(f"\n{'=' * 70}")
print("EXPLORATION COMPLETE")
print(f"{'=' * 70}")
print("Key findings to address in 02_cleaning.py:")
print("  - Null values in certain columns")
print("  - Negative fares and zero-distance trips")
print("  - Possible outliers in fare and distance")
print("  - Data may contain rows outside the expected date range")
print(f"{'=' * 70}")

spark.stop()
