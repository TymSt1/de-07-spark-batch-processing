\# Architecture — Project 7: Apache Spark Batch Processing



\## System Overview



This project runs a local Apache Spark cluster in Docker, processing 9.4 million NYC Yellow Taxi records through a five-stage batch pipeline. The cluster uses the official Apache Spark image (`apache/spark:3.5.3-python3`) with explicit master/worker commands, giving full control over the cluster setup.



We originally planned to use Bitnami's Spark image for its convenience (built-in `SPARK\_MODE` env vars), but Bitnami removed versioned tags from Docker Hub in late 2025, leaving only a `latest` tag — unsuitable for reproducible builds. The switch to the official image required explicit `command` entries and different volume paths (`/opt/spark/` vs `/opt/bitnami/spark/`), but the PySpark experience is identical.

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

│  │  01\_exploration   │     │  exploration       │                     │

│  │  02\_cleaning      │     └──────────────────┘                     │

│  │  03\_transforms    │                                              │

│  │  04\_spark\_sql     │                                              │

│  │  05\_optimization  │                                              │

│  └──────────────────┘                                              │

└────────────────────────────────────────────────────────────────────┘

```



\## Docker Services



\### spark-master



The cluster coordinator. It doesn't process data itself — it assigns tasks to workers and tracks their progress. Runs the Master Web UI on port 8080.



\- Image: `apache/spark:3.5.3-python3`

\- Command: `/opt/spark/bin/spark-class org.apache.spark.deploy.master.Master`

\- Port 7077: internal cluster communication (workers register here)

\- Port 8080: Master Web UI (running applications, completed jobs, worker status)

\- Health check: `curl -f http://localhost:8080` every 30s



Unlike Bitnami images (which use `SPARK\_MODE=master` to select the role), the official image requires an explicit `command` to start the master process. This gives more control and transparency — you see exactly what binary runs.



\### spark-worker-1 / spark-worker-2



The compute nodes. Each worker registers with the master via the `command` argument and receives task partitions to process. Two workers enable visible parallelism in the Spark UI.



\- Command: `/opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker spark://spark-master:7077`

\- 2 cores, 2 GB RAM each (configurable via `.env`)

\- Ports 8081/8082: individual worker UIs

\- `depends\_on: spark-master (condition: service\_healthy)` — prevents registration before master is ready



\### jupyter



Jupyter Lab for interactive exploration, connected to the same Spark cluster and shared volumes.



\- Image: `jupyter/pyspark-notebook:spark-3.5.0`

\- Port 8888: Jupyter Lab interface



\## Volume Architecture

```

de-07-spark-batch-processing/

├── data/

│   ├── raw/                          ← NYC Taxi Parquet (input, ~150MB)

│   │   ├── yellow\_tripdata\_2023-01.parquet

│   │   ├── yellow\_tripdata\_2023-02.parquet

│   │   └── yellow\_tripdata\_2023-03.parquet

│   └── processed/                    ← Pipeline outputs

│       ├── cleaned\_taxi/             ← 02\_cleaning (partitioned by year/month)

│       │   └── pickup\_year=2023/

│       │       ├── pickup\_month=1/

│       │       ├── pickup\_month=2/

│       │       └── pickup\_month=3/

│       ├── enriched\_taxi/            ← 03\_transformations (feature-enriched)

│       ├── agg\_hourly/               ← Hourly aggregation

│       ├── agg\_location/             ← Location aggregation

│       └── optimized\_taxi/           ← 05\_optimization (sorted + compressed)

├── src/                              ← PySpark job scripts (mounted at /opt/spark/jobs/)

├── notebooks/                        ← Jupyter notebooks

├── scripts/                          ← Data download utility

├── .env                              ← Resource configuration

├── Makefile                          ← All operations

└── docker-compose.yml                ← Cluster definition

```



Host volumes are bind-mounted into every Spark container:

\- `./data` → `/opt/spark/data` (all containers read/write the same data)

\- `./src` → `/opt/spark/jobs` (scripts available for spark-submit)



This means files edited on the host are immediately available inside containers, and Parquet output written by Spark appears on the host filesystem.



\## Data Pipeline Flow

```

┌──────────────────────────────────────────────────────────────────┐

│                    RAW PARQUET (3 files)                          │

│                    9,384,487 rows × 19 columns                   │

│                    Schema drift across files!                     │

└───────────────────────────┬──────────────────────────────────────┘

&nbsp;                           │

&nbsp;                  ┌────────▼────────┐

&nbsp;                  │ 01\_exploration   │  Profile schema, nulls,

&nbsp;                  │                  │  distributions, red flags

&nbsp;                  └────────┬────────┘

&nbsp;                           │

&nbsp;                  ┌────────▼────────┐

&nbsp;                  │ 02\_cleaning      │  8 business rules

&nbsp;                  │                  │  → 8,807,824 clean rows (93.9%)

&nbsp;                  │                  │  + 3 derived columns

&nbsp;                  └────────┬────────┘  Output: cleaned\_taxi/

&nbsp;                           │

&nbsp;                  ┌────────▼────────┐

&nbsp;                  │ 03\_transforms    │  9 features (time bucketing,

&nbsp;                  │                  │  rates, speed), window funcs

&nbsp;                  │                  │  (rank, percentile, rolling avg),

&nbsp;                  │                  │  multi-level aggregations

&nbsp;                  └────────┬────────┘  Output: enriched\_taxi/,

&nbsp;                           │           agg\_hourly/, agg\_location/

&nbsp;                  ┌────────▼────────┐

&nbsp;                  │ 04\_spark\_sql     │  7 SQL queries: CTEs, windows,

&nbsp;                  │                  │  subqueries, CASE, HAVING

&nbsp;                  │                  │  + DataFrame vs SQL comparison

&nbsp;                  └────────┬────────┘

&nbsp;                           │

&nbsp;                  ┌────────▼────────┐

&nbsp;                  │ 05\_optimization  │  Explain plans, pushdown,

&nbsp;                  │                  │  caching, broadcast joins,

&nbsp;                  │                  │  repartition, AQE

&nbsp;                  └────────────────┘  Output: optimized\_taxi/

```



\## Schema Drift Problem \& Solution



NYC TLC data has physical type mismatches across monthly files:



| Column | Jan 2023 | Feb/Mar 2023 |

|--------|----------|--------------|

| VendorID | BIGINT | INT |

| passenger\_count | DOUBLE | INT64 |

| Airport\_fee | (capitalized) | airport\_fee |



This is not logical schema drift (different column names) — it's a \*\*physical Parquet type mismatch\*\*. The data for `passenger\_count` is stored as DOUBLE in Jan's file and INT64 in Feb/Mar's files at the binary level.



\*\*What we tried (and why it failed):\*\*



1\. `mergeSchema=true` — Cannot merge incompatible physical types

2\. Explicit `StructType` schema with `DoubleType` — Vectorized Parquet reader rejects INT64→double coercion

3\. Disabling vectorized reader (`spark.sql.parquet.enableVectorizedReader=false`) — Non-vectorized reader also throws `ClassCastException: MutableDouble cannot be cast to MutableLong`



\*\*What works:\*\* Per-file normalization with union. Read each Parquet file individually (no schema enforcement), lowercase all column names, cast every column to a target type, then union all DataFrames. This is the standard production pattern for handling schema drift in data lakes.

```python

def read\_and\_normalize(spark, path):

&nbsp;   raw = spark.read.parquet(path)

&nbsp;   raw = raw.toDF(\*\[c.lower() for c in raw.columns])

&nbsp;   for col\_name, col\_type in TARGET\_COLUMNS:

&nbsp;       raw = raw.withColumn(col\_name, col(col\_name).cast(col\_type))

&nbsp;   return raw.select(\[col\_name for col\_name, \_ in TARGET\_COLUMNS])

```



\## Spark Execution Model (How Jobs Actually Run)



When you run `make submit job=02\_cleaning`:



1\. `spark-submit` sends the Python script to the \*\*driver\*\* (runs on spark-master in client mode)

2\. The driver creates a \*\*SparkSession\*\* and connects to the master's scheduler on port 7077

3\. The driver builds a \*\*DAG\*\* (Directed Acyclic Graph) of transformations

4\. When an \*\*action\*\* is called (`.count()`, `.write()`, `.show()`), the DAG is compiled into \*\*stages\*\*

5\. Each stage is split into \*\*tasks\*\* — one per data partition

6\. Tasks are distributed to \*\*executors\*\* running on the two workers

7\. Workers process their partitions in parallel and return results to the driver



This means:

\- `df.where(...)` doesn't execute immediately — it just adds a node to the DAG (lazy evaluation)

\- Only actions trigger actual computation

\- The Spark UI at `:4040` shows you this entire process in real time



\## Network Architecture



All 4 services share a single Docker bridge network (`spark-network`). Internal communication:



\- Workers → Master: register via `spark://spark-master:7077`

\- Master → Workers: assign tasks via the same RPC channel

\- Driver → Workers: data exchange for shuffle operations

\- All containers access shared volumes at `/opt/spark/data`



External ports exposed to host:

\- `:8080` — Master Web UI (cluster overview)

\- `:8081` — Worker 1 UI (executor details)

\- `:8082` — Worker 2 UI (executor details)

\- `:4040` — Application UI (live during job execution only)

\- `:7077` — Cluster communication

\- `:8888` — Jupyter Lab



\## Configuration



Resource tuning via `.env`:

```env

SPARK\_WORKER\_MEMORY=2g    # RAM per worker

SPARK\_WORKER\_CORES=2      # CPU cores per worker

SPARK\_MASTER\_UI\_PORT=8080

JUPYTER\_PORT=8888

```



SparkSession config in each script:

```python

.config("spark.executor.memory", "1g")         # RAM per executor

.config("spark.sql.shuffle.partitions", "8")    # Partitions after shuffle

.config("spark.sql.adaptive.enabled", "true")   # AQE auto-tuning

```



\## Design Decisions



| Decision | Choice | Why |

|----------|--------|-----|

| Image | `apache/spark:3.5.3-python3` | Bitnami removed versioned tags; official image is reproducible |

| Cluster mode | Standalone (1 master + 2 workers) | Simplest for local dev; same PySpark API as YARN/K8s |

| Submit mode | Client | Driver runs on master; easier to see logs |

| Data format | Parquet | Columnar, compressed, predicate pushdown support |

| Partitioning | By year/month | Matches natural query patterns (date-range filters) |

| Shuffle partitions | 8 (200 in optimization) | 8 matches our small cluster; 200 tests AQE coalescing |

