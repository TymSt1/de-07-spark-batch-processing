# Architecture — Project 7: Apache Spark Batch Processing

## System Overview

This project runs a local Apache Spark cluster in Docker, processing 9.4 million NYC Yellow Taxi records through a five-stage batch pipeline. The cluster uses the official Apache Spark image (`apache/spark:3.5.3-python3`) with explicit master/worker commands, giving full control over the cluster setup.

We originally planned to use Bitnami's Spark image for its convenience (built-in `SPARK_MODE` env vars), but Bitnami removed versioned tags from Docker Hub in late 2025, leaving only a `latest` tag — unsuitable for reproducible builds. The switch to the official image required explicit `command` entries and different volume paths (`/opt/spark/` vs `/opt/bitnami/spark/`), but the PySpark experience is identical.

```
┌────────────────────────────────────────────────────────────────────┐
│                     Docker Compose Network                         │
│                     (spark-network, bridge)                         │
│                                                                    │
│  ┌─────────────────┐     ┌──────────────────┐                     │
│  │   spark-master   │◄────│  spark-worker-1   │                     │
│  │                  │     │  2 cores / 2 GB   │                     │
│  │  Apache Spark    │     │  UI: :8081        │                     │
│  │  3.5.3           │     └──────────────────┘                     │
│  │                  │                                              │
│  │  Cluster mgr:    │     ┌──────────────────┐                     │
│  │    :7077         │◄────│  spark-worker-2   │                     │
│  │  Web UI:         │     │  2 cores / 2 GB   │                     │
│  │    :8080         │     │  UI: :8082        │                     │
│  │  App UI:         │     └──────────────────┘                     │
│  │    :4040 (live)  │                                              │
│  └────────┬─────────┘                                              │
│           │                                                        │
│           │ spark-submit (client mode)                              │
│           │                                                        │
│  ┌────────┴─────────┐     ┌──────────────────┐                     │
│  │  PySpark Jobs     │     │  Jupyter Lab      │                     │
│  │  /opt/spark/jobs/ │     │  :8888            │                     │
│  │                   │     │  Interactive       │                     │
│  │  01_exploration   │     │  exploration       │                     │
│  │  02_cleaning      │     └──────────────────┘                     │
│  │  03_transforms    │                                              │
│  │  04_spark_sql     │                                              │
│  │  05_optimization  │                                              │
│  └──────────────────┘                                              │
└────────────────────────────────────────────────────────────────────┘
```

## Docker Services

### spark-master

The cluster coordinator. It doesn't process data itself — it assigns tasks to workers and tracks their progress. Runs the Master Web UI on port 8080.

Configuration:
- Image: `apache/spark:3.5.3-python3`
- Command: `/opt/spark/bin/spark-class org.apache.spark.deploy.master.Master`
- Port 7077: internal cluster communication (workers register here)
- Port 8080: Master Web UI (running applications, completed jobs, worker status)
- Health check: `curl -f http://localhost:8080` every 30s

Unlike Bitnami images (which use `SPARK_MODE=master` to select the role), the official image requires an explicit `command` to start the master process. This gives more control and transparency — you see exactly what binary runs.

### spark-worker-1 / spark-worker-2

The compute nodes. Each worker registers with the master via the `command` argument and receives task partitions to process. Two workers enable visible parallelism in the Spark UI.

Configuration:
- Command: `/opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker spark://spark-master:7077`
- 2 cores, 2 GB RAM each (configurable via `.env`)
- Ports 8081/8082: individual worker UIs
- `depends_on: spark-master (condition: service_healthy)` — prevents registration before master is ready

### jupyter

Jupyter Lab for interactive exploration, connected to the same Spark cluster and shared volumes.

- Image: `jupyter/pyspark-notebook:spark-3.5.0`
- Port 8888: Jupyter Lab interface
- Connects to Spark master via `SPARK_MASTER=spark://spark-master:7077`

## Volume Architecture

```
de-07-spark-batch-processing/
├── data/
│   ├── raw/                          ← NYC Taxi Parquet (input, ~150MB)
│   │   ├── yellow_tripdata_2023-01.parquet
│   │   ├── yellow_tripdata_2023-02.parquet
│   │   └── yellow_tripdata_2023-03.parquet
│   └── processed/                    ← Pipeline outputs
│       ├── cleaned_taxi/             ← 02_cleaning (partitioned by year/month)
│       │   └── pickup_year=2023/
│       │       ├── pickup_month=1/
│       │       ├── pickup_month=2/
│       │       └── pickup_month=3/
│       ├── enriched_taxi/            ← 03_transformations (feature-enriched)
│       ├── agg_hourly/               ← Hourly aggregation
│       ├── agg_location/             ← Location aggregation
│       └── optimized_taxi/           ← 05_optimization (sorted + compressed)
├── src/                              ← PySpark job scripts (mounted at /opt/spark/jobs/)
├── notebooks/                        ← Jupyter notebooks
├── scripts/                          ← Data download utility
├── .env                              ← Resource configuration
├── Makefile                          ← All operations
└── docker-compose.yml                ← Cluster definition
```

Host volumes are bind-mounted into every Spark container:
- `./data` → `/opt/spark/data` (all containers read/write the same data)
- `./src` → `/opt/spark/jobs` (scripts available for spark-submit)

Files edited on the host are immediately available inside containers, and Parquet output written by Spark appears on the host filesystem.

## Data Pipeline Flow

```
┌──────────────────────────────────────────────────────────────────┐
│                    RAW PARQUET (3 files)                          │
│                    9,384,487 rows × 19 columns                   │
│                    Schema drift across files!                     │
└───────────────────────────┬──────────────────────────────────────┘
                            │
                   ┌────────▼────────┐
                   │ 01_exploration   │  Profile schema, nulls,
                   │                  │  distributions, red flags
                   └────────┬────────┘
                            │
                   ┌────────▼────────┐
                   │ 02_cleaning      │  8 business rules
                   │                  │  → 8,807,824 clean rows (93.9%)
                   │                  │  + 3 derived columns
                   └────────┬────────┘  Output: cleaned_taxi/
                            │
                   ┌────────▼────────┐
                   │ 03_transforms    │  9 features (time bucketing,
                   │                  │  rates, speed), window funcs
                   │                  │  (rank, percentile, rolling avg),
                   │                  │  multi-level aggregations
                   └────────┬────────┘  Output: enriched_taxi/,
                            │           agg_hourly/, agg_location/
                   ┌────────▼────────┐
                   │ 04_spark_sql     │  7 SQL queries: CTEs, windows,
                   │                  │  subqueries, CASE, HAVING
                   │                  │  + DataFrame vs SQL comparison
                   └────────┬────────┘
                            │
                   ┌────────▼────────┐
                   │ 05_optimization  │  Explain plans, pushdown,
                   │                  │  caching, broadcast joins,
                   │                  │  repartition, AQE
                   └────────────────┘  Output: optimized_taxi/
```

## Schema Drift Problem & Solution

NYC TLC data has physical type mismatches across monthly files:

| Column | Jan 2023 | Feb/Mar 2023 |
|--------|----------|--------------|
| VendorID | BIGINT | INT |
| passenger_count | DOUBLE | INT64 |
| Airport_fee | (capitalized) | airport_fee |

This is not logical schema drift (different column names) — it's a **physical Parquet type mismatch**. The data for `passenger_count` is stored as DOUBLE in Jan's file and INT64 in Feb/Mar's files at the binary level.

**What we tried (and why it failed):**

1. `mergeSchema=true` — Cannot merge incompatible physical types
2. Explicit `StructType` schema with `DoubleType` — Vectorized Parquet reader rejects INT64→double coercion
3. Disabling vectorized reader (`spark.sql.parquet.enableVectorizedReader=false`) — Non-vectorized reader also throws `ClassCastException: MutableDouble cannot be cast to MutableLong`

**What works:** Per-file normalization with union. Read each Parquet file individually (no schema enforcement), lowercase all column names, cast every column to a target type, then union all DataFrames. This is the standard production pattern for handling schema drift in data lakes.

```python
def read_and_normalize(spark, path):
    raw = spark.read.parquet(path)
    raw = raw.toDF(*[c.lower() for c in raw.columns])
    for col_name, col_type in TARGET_COLUMNS:
        raw = raw.withColumn(col_name, col(col_name).cast(col_type))
    return raw.select([col_name for col_name, _ in TARGET_COLUMNS])
```

## Spark Execution Model (How Jobs Actually Run)

When you run `make submit job=02_cleaning`:

1. `spark-submit` sends the Python script to the **driver** (runs on spark-master in client mode)
2. The driver creates a **SparkSession** and connects to the master's scheduler on port 7077
3. The driver builds a **DAG** (Directed Acyclic Graph) of transformations
4. When an **action** is called (`.count()`, `.write()`, `.show()`), the DAG is compiled into **stages**
5. Each stage is split into **tasks** — one per data partition
6. Tasks are distributed to **executors** running on the two workers
7. Workers process their partitions in parallel and return results to the driver

This means:
- `df.where(...)` doesn't execute immediately — it just adds a node to the DAG (lazy evaluation)
- Only actions trigger actual computation
- The Spark UI at `:4040` shows you this entire process in real time

## Network Architecture

All 4 services share a single Docker bridge network (`spark-network`). Internal communication:

- Workers → Master: register via `spark://spark-master:7077`
- Master → Workers: assign tasks via the same RPC channel
- Driver → Workers: data exchange for shuffle operations
- All containers access shared volumes at `/opt/spark/data`

External ports exposed to host:

| Port | Service | Purpose |
|------|---------|---------|
| :8080 | Master UI | Cluster overview, application list |
| :8081 | Worker 1 UI | Executor details for worker 1 |
| :8082 | Worker 2 UI | Executor details for worker 2 |
| :4040 | Application UI | Live job details (only during execution) |
| :7077 | Cluster RPC | Internal master-worker communication |
| :8888 | Jupyter Lab | Interactive notebook environment |

## Configuration

Resource tuning via `.env`:

```env
SPARK_WORKER_MEMORY=2g    # RAM per worker
SPARK_WORKER_CORES=2      # CPU cores per worker
SPARK_MASTER_UI_PORT=8080
JUPYTER_PORT=8888
```

SparkSession config in each script:

```python
.config("spark.executor.memory", "1g")         # RAM per executor
.config("spark.sql.shuffle.partitions", "8")    # Partitions after shuffle
.config("spark.sql.adaptive.enabled", "true")   # AQE auto-tuning
```

## Design Decisions

| Decision | Choice | Why |
|----------|--------|-----|
| Image | `apache/spark:3.5.3-python3` | Bitnami removed versioned tags; official image is reproducible |
| Cluster mode | Standalone (1 master + 2 workers) | Simplest for local dev; same PySpark API as YARN/K8s |
| Submit mode | Client | Driver runs on master; easier to see logs |
| Submit path | `/opt/spark/bin/spark-submit` | Not on `$PATH` in official image; must use full path |
| Data format | Parquet | Columnar, compressed, predicate pushdown support |
| Partitioning | By year/month | Matches natural query patterns (date-range filters) |
| Shuffle partitions | 8 (200 in optimization) | 8 matches our small cluster; 200 tests AQE coalescing |
