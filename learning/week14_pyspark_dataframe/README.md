# Week 14 – PySpark DataFrame

Rebuilt part of Project 1's Silver/Gold logic (originally dbt SQL) with the PySpark DataFrame API,
reading the raw JSON Lines files straight from the Unity Catalog Volume.

Notebook: `w14_pyspark_dataframe.py` (Databricks Free Edition, serverless, Photon)

## What was rebuilt
| Step | PySpark technique | Result |
|---|---|---|
| Read landing files | `spark.read.json`, `_metadata.file_path` | products 388, users 416, carts 421 rows (2 loads) |
| Shape Silver columns | `select`, `cast` to decimal, struct fields, `size()` | snake_case, no nested types |
| Nulls & business rules | `coalesce`, `when/otherwise` | brand null 184 → `Unknown`; `price_band`, `age_group` |
| Dedup latest version | `Window` + `row_number()` by `_extracted_at desc` | products 388 → 194, users 416 → 208, carts → 213 |
| Order lines | `posexplode` → `line_number` | 817 lines; grain `order_id × line_number` (12 duplicate `order_id × product_id` pairs) |
| Enrich & aggregate | left / inner / `left_anti` joins, broadcast, `groupBy` | revenue by category |
| Reconcile with dbt | `unionByName`, `exceptAll` | PySpark = dbt Silver = dbt Gold: 817 rows, 2,470 units, net 3,471,814.47; 0 row-level diffs |

## Key takeaways
- JSON schema inference triggers a job even without an action; declare a schema in production.
- `row_number()` + `orderBy` gives deterministic dedup; `dropDuplicates` does not.
- Window functions shuffle by the partition key; Photon runs a local top-K before the shuffle.
- Small dimension tables are broadcast automatically (`BroadcastHashJoin`, no shuffle on the fact side).
- Joining to a non-deduplicated (or SCD2) table by natural key silently multiplies rows.
- Use `unionByName` over `union`, and `exceptAll` over `subtract` for reconciliation.