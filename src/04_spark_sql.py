"""
04_spark_sql.py — SQL analytics on enriched NYC Taxi data.

What you'll learn:
- Registering DataFrames as temporary SQL views
- Writing complex SQL queries in Spark
- CTEs, subqueries, and CASE expressions
- Comparing DataFrame API vs SQL API (same results, different syntax)
- Creating and querying persistent views
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, round, avg, sum

# =============================================================================
# 1. SparkSession
# =============================================================================

spark = (
    SparkSession.builder
    .appName("04_spark_sql")
    .master("spark://spark-master:7077")
    .config("spark.executor.memory", "1g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

print("=" * 70)
print("04_spark_sql — SQL Analytics on Enriched Taxi Data")
print("=" * 70)

# =============================================================================
# 2. Load & Register as SQL Views
# =============================================================================

ENRICHED_PATH = "/opt/spark/data/processed/enriched_taxi/"

df = spark.read.parquet(ENRICHED_PATH)
df.createOrReplaceTempView("trips")

row_count = df.count()
print(f"  Registered 'trips' view: {row_count:,} rows, {len(df.columns)} columns")

# =============================================================================
# 3. Query 1 — Revenue by Time of Day (simple GROUP BY)
# =============================================================================

print(f"\n{'=' * 70}")
print("QUERY 1: Revenue by Time of Day")
print("=" * 70)

spark.sql("""
    SELECT
        time_of_day,
        COUNT(*)                        AS trip_count,
        ROUND(SUM(total_amount), 2)     AS total_revenue,
        ROUND(AVG(total_amount), 2)     AS avg_revenue,
        ROUND(AVG(tip_pct), 2)          AS avg_tip_pct,
        ROUND(AVG(trip_distance), 2)    AS avg_distance
    FROM trips
    GROUP BY time_of_day
    ORDER BY total_revenue DESC
""").show(truncate=False)

# =============================================================================
# 4. Query 2 — Top 10 Routes (pickup → dropoff pairs)
# =============================================================================

print(f"{'=' * 70}")
print("QUERY 2: Top 10 Most Popular Routes")
print("=" * 70)

spark.sql("""
    SELECT
        pulocationid                    AS pickup_zone,
        dolocationid                    AS dropoff_zone,
        COUNT(*)                        AS trip_count,
        ROUND(AVG(fare_amount), 2)      AS avg_fare,
        ROUND(AVG(trip_distance), 2)    AS avg_distance,
        ROUND(AVG(trip_duration_min), 2) AS avg_duration_min
    FROM trips
    GROUP BY pulocationid, dolocationid
    ORDER BY trip_count DESC
    LIMIT 10
""").show(truncate=False)

# =============================================================================
# 5. Query 3 — CTE: Hourly Demand with Peak Detection
# =============================================================================

print(f"{'=' * 70}")
print("QUERY 3: Hourly Demand with Peak Detection (CTE)")
print("=" * 70)

spark.sql("""
    WITH hourly AS (
        SELECT
            pickup_hour,
            COUNT(*)                    AS trip_count,
            ROUND(AVG(fare_amount), 2)  AS avg_fare,
            ROUND(AVG(avg_speed_mph), 2) AS avg_speed
        FROM trips
        GROUP BY pickup_hour
    ),
    stats AS (
        SELECT
            AVG(trip_count) AS mean_trips,
            STDDEV(trip_count) AS std_trips
        FROM hourly
    )
    SELECT
        h.pickup_hour,
        h.trip_count,
        h.avg_fare,
        h.avg_speed,
        CASE
            WHEN h.trip_count > s.mean_trips + s.std_trips THEN 'PEAK'
            WHEN h.trip_count < s.mean_trips - s.std_trips THEN 'LOW'
            ELSE 'NORMAL'
        END AS demand_level
    FROM hourly h
    CROSS JOIN stats s
    ORDER BY h.pickup_hour
""").show(24, truncate=False)

# =============================================================================
# 6. Query 4 — Subquery: Locations Above Average Revenue
# =============================================================================

print(f"{'=' * 70}")
print("QUERY 4: Pickup Locations with Above-Average Revenue (Subquery)")
print("=" * 70)

spark.sql("""
    SELECT
        pulocationid,
        COUNT(*)                        AS trip_count,
        ROUND(AVG(total_amount), 2)     AS avg_total,
        ROUND(SUM(total_amount), 2)     AS total_revenue
    FROM trips
    GROUP BY pulocationid
    HAVING AVG(total_amount) > (
        SELECT AVG(total_amount) FROM trips
    )
    ORDER BY total_revenue DESC
    LIMIT 15
""").show(truncate=False)

# =============================================================================
# 7. Query 5 — CASE Expressions: Payment Analysis
# =============================================================================

print(f"{'=' * 70}")
print("QUERY 5: Payment Method Analysis (CASE)")
print("=" * 70)

spark.sql("""
    SELECT
        CASE payment_type
            WHEN 1 THEN 'Credit Card'
            WHEN 2 THEN 'Cash'
            WHEN 3 THEN 'No Charge'
            WHEN 4 THEN 'Dispute'
            WHEN 5 THEN 'Unknown'
            WHEN 6 THEN 'Voided'
        END AS payment_method,
        COUNT(*)                            AS trip_count,
        ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS pct_of_trips,
        ROUND(AVG(total_amount), 2)         AS avg_total,
        ROUND(AVG(tip_amount), 2)           AS avg_tip,
        ROUND(AVG(tip_pct), 2)              AS avg_tip_pct
    FROM trips
    GROUP BY payment_type
    ORDER BY trip_count DESC
""").show(truncate=False)

# =============================================================================
# 8. Query 6 — Window in SQL: Daily Trends with Moving Average
# =============================================================================

print(f"{'=' * 70}")
print("QUERY 6: Daily Trends with 7-Day Moving Average (Window)")
print("=" * 70)

spark.sql("""
    WITH daily AS (
        SELECT
            pickup_date,
            COUNT(*)                        AS trip_count,
            ROUND(SUM(total_amount), 2)     AS daily_revenue,
            ROUND(AVG(trip_distance), 2)    AS avg_distance
        FROM trips
        GROUP BY pickup_date
    )
    SELECT
        pickup_date,
        trip_count,
        daily_revenue,
        avg_distance,
        ROUND(AVG(trip_count) OVER(
            ORDER BY pickup_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ), 0) AS trips_7day_ma,
        ROUND(AVG(daily_revenue) OVER(
            ORDER BY pickup_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ), 2) AS revenue_7day_ma
    FROM daily
    ORDER BY pickup_date
""").show(50, truncate=False)

# =============================================================================
# 9. Query 7 — Weekend vs Weekday Deep Dive
# =============================================================================

print(f"{'=' * 70}")
print("QUERY 7: Weekend vs Weekday by Time of Day")
print("=" * 70)

spark.sql("""
    SELECT
        is_weekend,
        time_of_day,
        COUNT(*)                        AS trip_count,
        ROUND(AVG(fare_amount), 2)      AS avg_fare,
        ROUND(AVG(tip_pct), 2)          AS avg_tip_pct,
        ROUND(AVG(avg_speed_mph), 2)    AS avg_speed,
        ROUND(AVG(passenger_count), 2)  AS avg_passengers
    FROM trips
    GROUP BY is_weekend, time_of_day
    ORDER BY is_weekend, trip_count DESC
""").show(truncate=False)

# =============================================================================
# 10. DataFrame API vs SQL — Same Query, Two Ways
# =============================================================================

print(f"{'=' * 70}")
print("COMPARISON: DataFrame API vs SQL (Top 5 locations by revenue)")
print("=" * 70)

# SQL version
print("\n  [SQL API]")
sql_result = spark.sql("""
    SELECT pulocationid, COUNT(*) AS trips, ROUND(SUM(total_amount), 2) AS revenue
    FROM trips GROUP BY pulocationid ORDER BY revenue DESC LIMIT 5
""")
sql_result.show(truncate=False)

# DataFrame version
print("  [DataFrame API]")
df_result = (
    df.groupBy("pulocationid")
    .agg(
        count("*").alias("trips"),
        round(sum("total_amount"), 2).alias("revenue"),
    )
    .orderBy(col("revenue").desc())
    .limit(5)
)
df_result.show(truncate=False)

# =============================================================================
# Done
# =============================================================================

print(f"\n{'=' * 70}")
print("SPARK SQL ANALYTICS COMPLETE")
print("=" * 70)
print("Key takeaway: SQL and DataFrame APIs produce identical execution plans.")
print("Use whichever feels more natural for the task at hand.")
print(f"\nNext: 05_optimization.py — Performance tuning & best practices")
print("=" * 70)

spark.stop()