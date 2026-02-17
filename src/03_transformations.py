"""
03_transformations.py — Feature engineering & aggregations on cleaned taxi data.

What you'll learn:
- Reading partitioned Parquet (output of 02_cleaning)
- Creating derived features with withColumn
- Window functions (ranking, running totals)
- GroupBy aggregations at multiple granularities
- Writing aggregated results for downstream use
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, round, avg, sum, min, max,
    hour, dayofweek, when, lit,
    dense_rank, percent_rank, lag,
    date_format
)
from pyspark.sql.window import Window

# =============================================================================
# 1. SparkSession
# =============================================================================

spark = (
    SparkSession.builder
    .appName("03_transformations")
    .master("spark://spark-master:7077")
    .config("spark.executor.memory", "1g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

print("=" * 70)
print("03_transformations — Feature Engineering & Aggregations")
print("=" * 70)

# =============================================================================
# 2. Read Cleaned Data
# =============================================================================

INPUT_PATH = "/opt/spark/data/processed/cleaned_taxi/"
OUTPUT_BASE = "/opt/spark/data/processed/"

df = spark.read.parquet(INPUT_PATH)
print(f"  Loaded {df.count():,} clean rows, {len(df.columns)} columns")

# =============================================================================
# 3. Feature Engineering — Trip-Level Enrichment
# =============================================================================

print(f"\n{'=' * 70}")
print("FEATURE ENGINEERING")
print("=" * 70)

# Time-based features
df = df.withColumn("pickup_hour", hour("tpep_pickup_datetime"))
df = df.withColumn("pickup_dow", dayofweek("tpep_pickup_datetime"))  # 1=Sun, 7=Sat
df = df.withColumn("pickup_date", date_format("tpep_pickup_datetime", "yyyy-MM-dd"))

# Time-of-day buckets
df = df.withColumn(
    "time_of_day",
    when((col("pickup_hour") >= 6) & (col("pickup_hour") < 10), "morning_rush")
    .when((col("pickup_hour") >= 10) & (col("pickup_hour") < 16), "midday")
    .when((col("pickup_hour") >= 16) & (col("pickup_hour") < 20), "evening_rush")
    .when((col("pickup_hour") >= 20) | (col("pickup_hour") < 2), "night")
    .otherwise("late_night")
)

# Weekend flag
df = df.withColumn(
    "is_weekend",
    when(col("pickup_dow").isin(1, 7), True).otherwise(False)
)

# Fare per mile (avoid division by zero)
df = df.withColumn(
    "fare_per_mile",
    when(col("trip_distance") > 0,
         round(col("fare_amount") / col("trip_distance"), 2))
    .otherwise(lit(0.0))
)

# Fare per minute
df = df.withColumn(
    "fare_per_min",
    when(col("trip_duration_min") > 0,
         round(col("fare_amount") / col("trip_duration_min"), 2))
    .otherwise(lit(0.0))
)

# Tip percentage
df = df.withColumn(
    "tip_pct",
    when(col("fare_amount") > 0,
         round((col("tip_amount") / col("fare_amount")) * 100, 2))
    .otherwise(lit(0.0))
)

# Speed (mph)
df = df.withColumn(
    "avg_speed_mph",
    when(col("trip_duration_min") > 0,
         round(col("trip_distance") / (col("trip_duration_min") / 60.0), 2))
    .otherwise(lit(0.0))
)

print("  Added: pickup_hour, pickup_dow, pickup_date, time_of_day")
print("  Added: is_weekend, fare_per_mile, fare_per_min, tip_pct, avg_speed_mph")
print(f"  Total columns: {len(df.columns)}")

# =============================================================================
# 4. Window Functions — Per-Location Analytics
# =============================================================================

print(f"\n{'=' * 70}")
print("WINDOW FUNCTIONS — Per Pickup Location")
print("=" * 70)

# Window: partition by pickup location, order by pickup time
loc_window = Window.partitionBy("pulocationid").orderBy("tpep_pickup_datetime")

# Rank trips within each location by fare (most expensive first)
fare_window = Window.partitionBy("pulocationid").orderBy(col("fare_amount").desc())

df = df.withColumn("trip_rank_by_fare", dense_rank().over(fare_window))
df = df.withColumn("fare_percentile", round(percent_rank().over(fare_window), 4))

# Running average fare per location (preceding 100 rows)
rolling_window = (
    Window.partitionBy("pulocationid")
    .orderBy("tpep_pickup_datetime")
    .rowsBetween(-100, 0)
)
df = df.withColumn("rolling_avg_fare", round(avg("fare_amount").over(rolling_window), 2))

print("  Added: trip_rank_by_fare, fare_percentile, rolling_avg_fare")

# Show top-fare trips from a busy location (JFK = location 132)
print("\n  Top 5 most expensive trips from JFK (location 132):")
df.where((col("pulocationid") == 132) & (col("trip_rank_by_fare") <= 5)) \
  .select("pulocationid", "trip_rank_by_fare", "fare_amount",
          "trip_distance", "tip_amount", "time_of_day") \
  .orderBy("trip_rank_by_fare") \
  .show(5, truncate=False)

# =============================================================================
# 5. Aggregation — Hourly Summary
# =============================================================================

print(f"{'=' * 70}")
print("AGGREGATION — Hourly Trip Summary")
print("=" * 70)

hourly_agg = df.groupBy("pickup_hour", "time_of_day").agg(
    count("*").alias("trip_count"),
    round(avg("trip_distance"), 2).alias("avg_distance"),
    round(avg("fare_amount"), 2).alias("avg_fare"),
    round(avg("tip_pct"), 2).alias("avg_tip_pct"),
    round(avg("trip_duration_min"), 2).alias("avg_duration_min"),
    round(avg("avg_speed_mph"), 2).alias("avg_speed"),
).orderBy("pickup_hour")

hourly_agg.show(24, truncate=False)

# =============================================================================
# 6. Aggregation — Location Summary (Top 20 busiest)
# =============================================================================

print(f"{'=' * 70}")
print("AGGREGATION — Top 20 Busiest Pickup Locations")
print("=" * 70)

location_agg = df.groupBy("pulocationid").agg(
    count("*").alias("trip_count"),
    round(avg("fare_amount"), 2).alias("avg_fare"),
    round(avg("tip_pct"), 2).alias("avg_tip_pct"),
    round(avg("trip_distance"), 2).alias("avg_distance"),
    round(avg("trip_duration_min"), 2).alias("avg_duration"),
    round(avg("avg_speed_mph"), 2).alias("avg_speed"),
).orderBy(col("trip_count").desc())

location_agg.show(20, truncate=False)

# =============================================================================
# 7. Aggregation — Weekend vs Weekday Comparison
# =============================================================================

print(f"{'=' * 70}")
print("AGGREGATION — Weekend vs Weekday")
print("=" * 70)

weekend_agg = df.groupBy("is_weekend").agg(
    count("*").alias("trip_count"),
    round(avg("trip_distance"), 2).alias("avg_distance"),
    round(avg("fare_amount"), 2).alias("avg_fare"),
    round(avg("tip_pct"), 2).alias("avg_tip_pct"),
    round(avg("trip_duration_min"), 2).alias("avg_duration"),
    round(avg("passenger_count"), 2).alias("avg_passengers"),
).orderBy("is_weekend")

weekend_agg.show()

# =============================================================================
# 8. Write Enriched + Aggregated Data
# =============================================================================

print(f"\n{'=' * 70}")
print("WRITING OUTPUT")
print("=" * 70)

# Enriched trip-level data
ENRICHED_PATH = OUTPUT_BASE + "enriched_taxi/"
df.write.mode("overwrite").partitionBy("pickup_year", "pickup_month").parquet(ENRICHED_PATH)
print(f"  Enriched trips → {ENRICHED_PATH}")

# Hourly aggregation
HOURLY_PATH = OUTPUT_BASE + "agg_hourly/"
hourly_agg.write.mode("overwrite").parquet(HOURLY_PATH)
print(f"  Hourly summary  → {HOURLY_PATH}")

# Location aggregation
LOCATION_PATH = OUTPUT_BASE + "agg_location/"
location_agg.write.mode("overwrite").parquet(LOCATION_PATH)
print(f"  Location summary → {LOCATION_PATH}")

# =============================================================================
# Done
# =============================================================================

print(f"\n{'=' * 70}")
print("TRANSFORMATIONS COMPLETE")
print("=" * 70)
print("Next: 04_spark_sql.py — SQL analytics on the enriched data")
print("=" * 70)

spark.stop()