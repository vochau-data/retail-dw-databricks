# Week 13 — Spark Architecture (Databricks Free Edition)

Notebook: [`w13_spark_architecture.py`](./w13_spark_architecture.py) · Compute: Serverless · Spark 4.2.0 (Photon)
Data: `retail_dw.dbt_dev_gold.fact_sales` (Project 1, 817 rows) and `samples.tpch.orders` (7.5 million rows)

## 1. The big picture

```
Notebook / dbt (client)  ──Spark Connect──►  DRIVER (plans & schedules work)
                                               │
                                ┌──────────────┼──────────────┐
                                ▼              ▼              ▼
                            EXECUTOR       EXECUTOR       EXECUTOR   (each task processes 1 partition)
```

- **Driver**: receives the plan, optimizes it (Catalyst), splits it into tasks, collects the results.
- **Executor**: does the actual data processing, in parallel, one task per partition.
- **Serverless / Spark Connect**: the notebook is only a **client**; the driver and executors run on a cluster managed by Databricks.
  Evidence: `type(spark)` = `pyspark.sql.connect.session.SparkSession`. No `sparkContext`, no `df.rdd`, no Spark UI.

## 2. Lazy evaluation — Transformations vs Actions

| Type | Examples | Behavior |
|---|---|---|
| Transformation | `filter`, `select`, `withColumn`, `groupBy`, `join` | Only adds a step to the plan |
| Action | `count`, `show`, `display`, `collect`, `write` | Sends the plan to the driver and executes it |

- `filter → select → withColumn`: **0.038 s** (no data read yet). `count()`: **4.4 s**, 662 rows.
- A wrong column name does not fail at the transformation; `UNRESOLVED_COLUMN` only appears when an action runs.
- 4.4 s for 662 rows is mostly **fixed overhead** (sending the plan, scheduling tasks), not Spark being slow.

## 3. Execution plans — `explain()`

Parsed → Analyzed (columns & types resolved) → Optimized (Catalyst) → Physical. Read **bottom-up**; ignore `#ids`, `s3://` paths and empty `[]`.

- **Column pruning**: `ReadSchema` lists only 5 of the 15 columns of `fact_sales`.
- **Predicate pushdown**: `DataFilters: [isnotnull(quantity), quantity >= 2]` is applied inside the Scan.
- The optimizer collapses two `Project` nodes into one and adds `isnotnull` automatically.

## 4. Narrow vs Wide — Shuffle

| Type | Needs data from other partitions? | Examples |
|---|---|---|
| Narrow | No | `filter`, `select`, `withColumn` |
| Wide | Yes — rows with the same key must be brought together | `groupBy`, `join`, `distinct`, `orderBy`, window functions |

- Shuffle = `Exchange hashpartitioning(<key>, N)`: data is written to disk and sent over the network → **the most expensive operation**.
- `fact_sales.groupBy(product_sk)`: **no Exchange** (1 file, 1 partition → all rows are already together).
- `orders.groupBy(o_custkey)`: `partial_sum` → `Exchange hashpartitioning(o_custkey, 287)` → `finalmerge_sum`.
- **Partial aggregation**: pre-aggregate before the shuffle to reduce the data sent over the network.
- `distinct` is executed as a `GroupingAgg` with no aggregate functions.

## 5. Partitions, AQE, Query Profile

| Table | numFiles | Size | Partitions on read |
|---|---|---|---|
| fact_sales | 1 | 37 KB | 1 (817 rows) |
| samples.tpch.orders | 3 | 180 MB | 3 (3.39M / 3.39M / 0.73M — slight skew) |

- Counting partitions on serverless: `F.spark_partition_id()` (`df.rdd.getNumPartitions()` is not available).
- **AQE** coalesced the post-shuffle partitions from **287 → 6** because the pre-aggregated data was small.
- A "Spark partition" (a chunk of data for one task) ≠ a "Delta table partition" (a folder, `partitionColumns`).

Query Profile of `orders_by_cust.orderBy(desc).show(5)` — 1.37 s total, 12 tasks, 90% in Photon:

```
Scan orders          7.50M rows   747 ms   (read 52 MB of 180 MB thanks to column pruning)
Partial aggregate    1.36M rows   264 ms
Shuffle              1.36M rows   161 ms
Final aggregate      ~500K customers  114 ms
Top K per partition  48 rows       54 ms
Shuffle              48 rows        8 ms
Final Top K          top 5          0 ms
```

## 6. Lessons & tips

- See `Exchange` → think shuffle; optimize by filtering/aggregating before the shuffle.
- A wide transformation **may** need a shuffle — the optimizer decides based on how the data is currently partitioned.
- Spark is built for large data; for small data, pandas/DuckDB are faster.
- Free Edition: remove `displayMode=resultsMode&` from the URL if the code or "See performance" disappears;
  Query Profile: under the cell → See performance → click the statement → See query profile.
- Don't keep intentionally failing cells when using Run all (it stops at the first error → `NameError` in later cells).

## 7. Self-check questions

1. On serverless, is the notebook the driver or a client? What is the evidence?
2. Why does a wrong column name only fail when an action is called?
3. Which line in `explain()` proves column pruning? Predicate pushdown?
4. Why does `groupBy` on `fact_sales` not shuffle, while on `orders` it does?
5. How does `partial_sum` help the shuffle?
6. What did AQE change in the `orders` query, and why is it beneficial?