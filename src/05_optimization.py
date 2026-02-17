"""
05_optimization.py — Performance tuning & best practices.

What you'll learn:
- Explain plans (logical vs physical)
- Catalyst optimizer & predicate pushdown
- Partitioning strategies & their impact
- Caching vs persistence levels
- Broadcast joins for small tables
- Repartitioning & coalescing
- AQE (Adaptive Query Execution) in action
"""

import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, round, avg, sum, lit, broadcast
)

# =============================================================================
# 1. SparkSession — with AQE enabled
# =============================================================================

spark = (
    SparkSession.builder
    .appName("05_optimization")
    .master("spark://spark-master:7077")
    .config("spark.executor.memory", "1g")
    .config("spark.sql.shuffle.partitions", "200")      # intentionally high
    .config("spark.sql.adaptive.enabled", "true")        # AQE on
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .getOrCreate()
)

print("=" * 70)
print("05_optimization — Performance Tuning & Best Practices")
print("=" * 70)

# =============================================================================
# 2. Load Data
# =============================================================================

ENRICHED_PATH = "/opt/spark/data/processed/enriched_taxi/"
OUTPUT_BASE = "/opt/spark/data/processed/"

df = spark.read.parquet(ENRICHED_PATH)
print(f"  Loaded {df.count():,} rows, {df.rdd.getNumPartitions()} partitions")

# =============================================================================
# 3. Explain Plans — Understanding the Optimizer
# =============================================================================

print(f"\n{'=' * 70}")
print("SECTION 1: EXPLAIN PLANS")
print("=" * 70)

query = (
    df.where(col("pickup_hour").between(7, 9))
    .where(col("trip_distance") > 2.0)
    .groupBy("pulocationid")
    .agg(
        count("*").alias("trips"),
        round(avg("fare_amount"), 2).alias("avg_fare"),
    )
    .orderBy(col("trips").desc())
    .limit(10)
)

print("\n  --- Physical Plan (what Spark actually executes) ---")
query.explain("simple")

print("\n  --- Full Plan (parsed → analyzed → optimized → physical) ---")
query.explain("extended")

print("\n  Note: Look for 'PushedFilters' — Spark pushes predicates into")
print("  the Parquet reader so irrelevant row groups are skipped entirely.")

# =============================================================================
# 4. Predicate Pushdown — Proof
# =============================================================================

print(f"\n{'=' * 70}")
print("SECTION 2: PREDICATE PUSHDOWN")
print("=" * 70)

# Query WITH pushdown-friendly filter (on partitioned column)
print("\n  [A] Filter on partition column (pickup_month = 1):")
q_partition = df.where(col("pickup_month") == 1)
q_partition.explain("simple")

# Query with filter on non-partition column
print("\n  [B] Filter on non-partition column (pickup_hour = 8):")
q_nonpart = df.where(col("pickup_hour") == 8)
q_nonpart.explain("simple")

print("\n  Partition pruning skips entire directories.")
print("  Column-level pushdown skips row groups within files.")

# =============================================================================
# 5. Caching — Timing Comparison
# =============================================================================

print(f"\n{'=' * 70}")
print("SECTION 3: CACHING PERFORMANCE")
print("=" * 70)

def timed_count(dataframe, label):
    start = time.time()
    c = dataframe.count()
    elapsed = time.time() - start
    print(f"  {label:<40} {c:>10,} rows  {elapsed:.3f}s")
    return elapsed

# Uncached — reads from Parquet every time
t1 = timed_count(df, "[Uncached] First count")
t2 = timed_count(df, "[Uncached] Second count")

# Cache and materialize
df.cache()
t3 = timed_count(df, "[Caching] Materialize into memory")
t4 = timed_count(df, "[Cached] From memory")

print(f"\n  Speedup: {t2/t4:.1f}x faster from cache")
print(f"  Cache storage: {spark.sparkContext._jvm.org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK().description()}")

df.unpersist()

# =============================================================================
# 6. Repartitioning — Impact on Parallelism
# =============================================================================

print(f"\n{'=' * 70}")
print("SECTION 4: REPARTITIONING")
print("=" * 70)

print(f"\n  Original partitions: {df.rdd.getNumPartitions()}")

# Repartition by column (hash partitioning)
df_repart = df.repartition(16, "pulocationid")
print(f"  After repartition(16, 'pulocationid'): {df_repart.rdd.getNumPartitions()}")

# Coalesce (reduce without shuffle)
df_coalesced = df.coalesce(4)
print(f"  After coalesce(4): {df_coalesced.rdd.getNumPartitions()}")

# Timing comparison: aggregation on repartitioned vs original
print("\n  Aggregation speed comparison:")
agg_query = lambda d: d.groupBy("pulocationid").agg(count("*")).collect()

start = time.time()
agg_query(df)
t_orig = time.time() - start
print(f"    Original ({df.rdd.getNumPartitions()} partitions):     {t_orig:.3f}s")

start = time.time()
agg_query(df_repart)
t_repart = time.time() - start
print(f"    Repartitioned (16, by location): {t_repart:.3f}s")

print("\n  Key insight: Repartitioning by a groupBy key co-locates data,")
print("  reducing shuffle during aggregation — but the repartition itself costs.")

# =============================================================================
# 7. Broadcast Join — Small Table Optimization
# =============================================================================

print(f"\n{'=' * 70}")
print("SECTION 5: BROADCAST JOIN")
print("=" * 70)

# Create a small lookup table (payment types)
payment_lookup = spark.createDataFrame([
    (1, "Credit Card"),
    (2, "Cash"),
    (3, "No Charge"),
    (4, "Dispute"),
    (5, "Unknown"),
    (6, "Voided"),
], ["payment_type", "payment_name"])

# Regular join
print("\n  [A] Regular join:")
start = time.time()
regular = df.join(payment_lookup, "payment_type")
regular.groupBy("payment_name").agg(count("*").alias("trips")).collect()
t_regular = time.time() - start
print(f"      Time: {t_regular:.3f}s")
regular.explain("simple")

# Broadcast join
print("\n  [B] Broadcast join:")
start = time.time()
bcast = df.join(broadcast(payment_lookup), "payment_type")
bcast.groupBy("payment_name").agg(count("*").alias("trips")).collect()
t_bcast = time.time() - start
print(f"      Time: {t_bcast:.3f}s")
bcast.explain("simple")

print(f"\n  Broadcast sends the small table to every executor,")
print(f"  eliminating the shuffle of the large table entirely.")

# =============================================================================
# 8. Write Optimization — Partitioned & Sorted Output
# =============================================================================

print(f"\n{'=' * 70}")
print("SECTION 6: OPTIMIZED WRITE")
print("=" * 70)

OPT_PATH = OUTPUT_BASE + "optimized_taxi/"

start = time.time()
(
    df.repartition(8, "pickup_month")
    .sortWithinPartitions("pulocationid", "tpep_pickup_datetime")
    .write
    .mode("overwrite")
    .partitionBy("pickup_year", "pickup_month")
    .option("compression", "snappy")
    .parquet(OPT_PATH)
)
write_time = time.time() - start

print(f"  Written to: {OPT_PATH}")
print(f"  Write time: {write_time:.2f}s")
print(f"  Strategy: repartition(8) → sort within → partition by year/month")
print(f"  Compression: snappy (fast, good ratio)")

# Verify
opt_df = spark.read.parquet(OPT_PATH)
print(f"  Verification: {opt_df.count():,} rows")

# =============================================================================
# 9. AQE in Action
# =============================================================================

print(f"\n{'=' * 70}")
print("SECTION 7: ADAPTIVE QUERY EXECUTION (AQE)")
print("=" * 70)

print(f"\n  spark.sql.shuffle.partitions = 200 (intentionally high)")
print(f"  AQE will automatically coalesce empty/small partitions at runtime.")

# Run a query that would normally produce 200 shuffle partitions
aqe_query = (
    df.groupBy("pulocationid", "time_of_day")
    .agg(
        count("*").alias("trips"),
        round(avg("fare_amount"), 2).alias("avg_fare"),
    )
)

aqe_query.explain("simple")
result = aqe_query.collect()
print(f"\n  Result: {len(result)} rows from groupBy")
print(f"  AQE coalesced shuffle partitions automatically.")
print(f"  Check 'AdaptiveSparkPlan' and 'CoalescedPartitions' in the plan above.")

# =============================================================================
# Summary
# =============================================================================

print(f"\n{'=' * 70}")
print("OPTIMIZATION SUMMARY")
print("=" * 70)
print("""
  1. EXPLAIN PLANS    — Always check what Spark actually does
  2. PREDICATE PUSH   — Filters pushed to Parquet reader (free speedup)
  3. CACHING          — Cache hot DataFrames; unpersist when done
  4. REPARTITIONING   — Align partitions with groupBy/join keys
  5. BROADCAST JOIN   — Small tables → broadcast to avoid shuffle
  6. WRITE STRATEGY   — Partition + sort + compress for downstream speed
  7. AQE              — Let Spark auto-tune shuffle partitions at runtime

  These techniques apply to any Spark job at any scale.
""")
print("=" * 70)
print("PROJECT 7 — ALL SCRIPTS COMPLETE")
print("=" * 70)

spark.stop()