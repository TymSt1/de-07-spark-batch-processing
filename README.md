\# Project 7: Apache Spark — Batch Processing at Scale



\## Overview



Batch processing pipeline built on Apache Spark 3.5.3, processing \*\*9.4 million NYC Yellow Taxi records\*\* (Jan–Mar 2023) through exploration, cleaning, transformation, SQL analytics, and performance optimization.



\## Architecture

```

┌─────────────────────────────────────────────────────┐

│                  Spark Cluster                       │

│  ┌──────────┐  ┌──────────┐  ┌──────────┐          │

│  │  Master   │  │ Worker 1 │  │ Worker 2 │          │

│  │  :8080    │  │ 2C / 2GB │  │ 2C / 2GB │          │

│  └──────────┘  └──────────┘  └──────────┘          │

│                                                      │

│  ┌──────────────────────────────────────────┐       │

│  │            Jupyter :8888                  │       │

│  └──────────────────────────────────────────┘       │

└─────────────────────────────────────────────────────┘

&nbsp;        │                          │

&nbsp;   Raw Parquet                Processed Parquet

&nbsp;   (150MB, 3 files)           (cleaned, enriched,

&nbsp;                               partitioned, optimized)

```



\## Pipeline Scripts



| Script | Purpose | Key Concepts |

|--------|---------|-------------|

| `01\_exploration.py` | Load data, inspect schema, quality checks | Per-file schema normalization, null analysis, value distributions |

| `02\_cleaning.py` | Apply 8 business rules, write clean Parquet | Filtering, null handling, derived columns, partitioned writes |

| `03\_transformations.py` | Feature engineering \& aggregations | Window functions, time bucketing, rolling averages, multi-level groupBy |

| `04\_spark\_sql.py` | SQL analytics on enriched data | CTEs, subqueries, CASE, window functions in SQL, DataFrame vs SQL comparison |

| `05\_optimization.py` | Performance tuning \& best practices | Explain plans, predicate pushdown, caching, broadcast joins, AQE, repartitioning |



\## Data Pipeline Flow

```

Raw Parquet (9.4M rows, 3 files with schema drift)

&nbsp;   │

&nbsp;   ├── 01\_exploration.py → Schema analysis, quality profiling

&nbsp;   │

&nbsp;   ├── 02\_cleaning.py → 8 rules applied, 6% dropped → 8.8M clean rows

&nbsp;   │       Output: /processed/cleaned\_taxi/ (partitioned by year/month)

&nbsp;   │

&nbsp;   ├── 03\_transformations.py → 9 derived features, window functions

&nbsp;   │       Output: /processed/enriched\_taxi/

&nbsp;   │       Output: /processed/agg\_hourly/

&nbsp;   │       Output: /processed/agg\_location/

&nbsp;   │

&nbsp;   ├── 04\_spark\_sql.py → 7 analytical queries (CTEs, windows, subqueries)

&nbsp;   │

&nbsp;   └── 05\_optimization.py → Benchmarks, tuning, optimized write

&nbsp;           Output: /processed/optimized\_taxi/

```



\## Real-World Challenge: Parquet Schema Drift



NYC TLC data has \*\*physical type mismatches\*\* across monthly files:



| Column | Jan 2023 | Feb/Mar 2023 |

|--------|----------|--------------|

| `VendorID` | BIGINT | INT |

| `passenger\_count` | DOUBLE | INT64 |

| `Airport\_fee` | (capitalized) | `airport\_fee` |



Neither `mergeSchema`, explicit schemas, nor disabling the vectorized reader can fix physical type conflicts. The solution: \*\*read each file individually, normalize column names to lowercase, cast all columns to target types, then union\*\* — a production pattern for handling schema drift in data lakes.



\## Cleaning Rules Applied



1\. Date range: Jan–Mar 2023 only

2\. Dropoff must be after pickup

3\. Passenger count: 1–6

4\. Trip distance: 0–200 miles

5\. Fare: $0–$1,000

6\. Total amount > $0

7\. Valid payment type (1–6)

8\. Valid vendor ID (1–2)



\*\*Result: 8,807,824 clean rows from 9,384,487 raw (93.9% retention)\*\*



\## Optimization Techniques Demonstrated



\- \*\*Explain Plans\*\* — Logical vs physical plan inspection

\- \*\*Predicate Pushdown\*\* — Filters pushed into Parquet reader (partition pruning + row group skipping)

\- \*\*Caching\*\* — In-memory persistence with benchmarked speedup

\- \*\*Repartitioning\*\* — Hash partitioning by groupBy key vs coalesce

\- \*\*Broadcast Joins\*\* — Small lookup table broadcast to avoid shuffle

\- \*\*Write Strategy\*\* — Repartition → sort within → snappy compression

\- \*\*AQE\*\* — Adaptive coalescing of 200 shuffle partitions at runtime



\## Quick Start

```bash

\# Start the cluster

make up



\# Run all scripts in order

make submit job=01\_exploration

make submit job=02\_cleaning

make submit job=03\_transformations

make submit job=04\_spark\_sql

make submit job=05\_optimization



\# Monitor at http://localhost:8080 (Spark UI)

\# Jupyter at http://localhost:8888



\# Stop

make down

```



\## Tech Stack



\- \*\*Apache Spark 3.5.3\*\* (1 master + 2 workers)

\- \*\*PySpark\*\* (DataFrame API + Spark SQL)

\- \*\*Parquet\*\* (columnar storage with snappy compression)

\- \*\*Docker Compose\*\* (cluster orchestration)

\- \*\*NYC Yellow Taxi\*\* dataset (TLC public data, Jan–Mar 2023)



\## Key Learnings



\- Parquet schema drift is a real production problem — defensive per-file loading is the standard pattern

\- Spark SQL and DataFrame API generate identical execution plans under the hood

\- Broadcast joins eliminate shuffle entirely for small-table lookups

\- AQE automatically optimizes partition counts at runtime — set high, let Spark coalesce

\- Predicate pushdown is "free" optimization — structure your data and filters to exploit it

\- Window functions enable powerful per-group analytics without self-joins

