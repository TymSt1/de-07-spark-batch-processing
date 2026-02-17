# Spark UI Guide — How to Verify What Our Pipeline Did

The Spark Web UI is your window into how Spark actually executed your jobs. Here's how to use each tab to validate the work from this project.

## Accessing the UIs

| URL | What it shows | When it's available |
|-----|---------------|-------------------|
| http://localhost:8080 | Master UI — cluster overview | Always (while cluster is running) |
| http://localhost:8081 | Worker 1 — executor details | Always |
| http://localhost:8082 | Worker 2 — executor details | Always |
| http://localhost:4040 | Application UI — job details | Only while a job is running |

Port 4040 is the most important one. It's the live dashboard for the currently running Spark application. It disappears when the job finishes. If you want to inspect a completed job, you need the Spark History Server (not configured in this project, but the Master UI retains basic completion info).

## Master UI (http://localhost:8080)

### What to look for

**Workers tab:** You should see 2 workers registered, each with 2 cores and 2 GB RAM. If you see fewer, a worker container may not have started properly.

**Running Applications:** While a job is executing (e.g., `make submit job=03_transformations`), you'll see it listed here with its App ID (like `app-20260217180845-0004`). Click it to get more detail.

**Completed Applications:** After a job finishes, it moves here. You can see how long each job took, how many cores it used, and whether it completed or failed.

### What to verify from our project

After running all 5 scripts, you should see 5 completed applications listed in reverse chronological order. Each should show exit status 0 (successful).

## Application UI (http://localhost:4040) — The Deep Dive

This is where you learn the most. Open it while a job is running.

### Jobs Tab

Shows every Spark **action** that triggered computation. For `02_cleaning.py`, you'll see jobs for:
- The initial `raw_df.count()` (to compute raw row count)
- Each `count_failing()` call (one per cleaning rule)
- The `clean_df.count()` (to compute clean row count)
- The `.write.parquet()` call
- The verification `.count()`

Each job shows its duration, number of stages, and success/failure status. Click into any job to see its stages.

### Stages Tab

Each job is broken into stages at **shuffle boundaries**. A stage is a sequence of transformations that can run without exchanging data between executors.

For example, in `05_optimization.py`'s broadcast join:
- The regular join might show 3 stages (read big table, read small table, shuffle + join)
- The broadcast join shows 2 stages (read big table, broadcast + join — no shuffle)

This is where you can actually **see** the broadcast optimization working.

**What to look for in each stage:**
- **Tasks:** How many parallel tasks ran (should roughly match your partition count)
- **Shuffle Read/Write:** Data moved between executors. Less shuffle = better performance
- **Duration:** Time from first task to last task in the stage

### Storage Tab

Shows cached DataFrames. When `02_cleaning.py` calls `raw_df.cache()` and then `clean_df.cache()`, they appear here with:
- **Storage Level:** MEMORY_AND_DISK (Spark's default cache level)
- **Cached Partitions:** How many partitions are in memory vs spilled to disk
- **Size in Memory:** How much RAM the cache uses

After `unpersist()` is called, they disappear. In `05_optimization.py`, you can watch the cache appear and disappear in real time.

### SQL / DataFrame Tab

The most informative tab for understanding optimization. Every DataFrame operation and SQL query shows its **query plan** as a visual DAG.

**For `04_spark_sql.py` queries**, click into any query to see:

1. **The plan diagram** — boxes connected by arrows showing the execution flow
2. **Scan nodes** — at the bottom, showing which files were read
3. **Filter nodes** — showing where predicates were pushed down
4. **Exchange nodes** — showing shuffles (the expensive part)
5. **HashAggregate nodes** — showing where groupBy happens

**What to look for:**
- **PushedFilters** in Scan nodes: These are predicates that Spark pushed into the Parquet reader. For `05_optimization.py`'s predicate pushdown proof, you should see `pickup_month = 1` pushed into the scan — meaning entire partition directories were skipped.
- **BroadcastHashJoin vs SortMergeJoin**: In the broadcast join demo, you should see `BroadcastHashJoin` (small table sent to all executors) instead of `SortMergeJoin` (both tables shuffled).
- **AdaptiveSparkPlan**: Wraps the entire plan when AQE is enabled. The `isFinalPlan=true` annotation means AQE has already optimized it at runtime.

### Environment Tab

Shows all Spark configuration. Verify our settings:
- `spark.executor.memory` = 1g
- `spark.sql.shuffle.partitions` = 8 (or 200 in optimization script)
- `spark.sql.adaptive.enabled` = true (in optimization script)

### Executors Tab

Shows each executor's resource usage:
- **Storage Memory:** How much cache each executor holds
- **Shuffle Read/Write:** Data movement per executor
- **Task Time:** Total compute time per executor

Ideally, task time should be roughly equal across executors — if one executor does 80% of the work, your data might be skewed.

## Practical Walkthrough: Watching 05_optimization.py

This is the best script to observe in the UI because it demonstrates multiple optimization techniques:

1. **Start the job:** `make submit job=05_optimization`
2. **Immediately open** http://localhost:4040

### Section 3 — Caching

Watch the **Storage** tab:
- You'll see the DataFrame appear when `.cache()` materializes it
- Note the "Size in Memory" and "Cached Partitions" values
- The second `.count()` should complete much faster (visible in Jobs tab durations)
- After `unpersist()`, the entry disappears from Storage

### Section 5 — Broadcast Join

In the **SQL/DataFrame** tab, compare the two join queries:

**Regular join plan:**
```
SortMergeJoin
├── Exchange (shuffle big table by payment_type)
│   └── FileScan parquet [8.8M rows]
└── Exchange (shuffle small table by payment_type)
    └── LocalTableScan [6 rows]
```

**Broadcast join plan:**
```
BroadcastHashJoin
├── FileScan parquet [8.8M rows]       ← no shuffle!
└── BroadcastExchange
    └── LocalTableScan [6 rows]        ← tiny table sent to all executors
```

The key difference: no `Exchange` node on the big table. That's the shuffle eliminated.

### Section 7 — AQE

We set `shuffle.partitions=200` intentionally high. In the SQL tab:
- The plan wraps everything in `AdaptiveSparkPlan`
- Look for `CoalescedPartitions` — AQE automatically reduced 200 partitions to a smaller number
- The actual partition count depends on data size; for our ~8.8M rows, AQE typically coalesces to 1–8 partitions

## Worker UIs (http://localhost:8081 / :8082)

Less commonly used but useful for:
- **Running Executors:** See which executors are active on each worker
- **Finished Executors:** See executor logs (click "stderr" link for full Spark logs)
- **Resource usage:** Verify each worker has the configured cores and memory

## Tips

- The Application UI (:4040) only exists while a job is running. For long jobs like `03_transformations`, you have several minutes to explore it.
- If a job fails, the Master UI (:8080) still shows it under "Completed Applications" with a FAILED status. Click into it, then check the executor stderr logs for the stack trace.
- The "DAG Visualization" in the Stages tab is clickable — hover over nodes to see metrics for each operation.
- Multiple simultaneous `spark-submit` calls each get their own Application UI: the first on :4040, the second on :4041, etc.
- To get more time exploring the UI, add a `time.sleep(300)` at the end of a script before `spark.stop()` — this keeps the Application UI alive for 5 minutes after the job logic completes.
