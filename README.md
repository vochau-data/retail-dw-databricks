# Retail Data Warehouse on Databricks — Kimball Star Schema with dbt

End-to-end data engineering project: extract retail data from a public REST API, land it on
**Databricks (Free Edition)**, model it into a **Kimball star schema** with **dbt**
(SCD Type 1, SCD Type 2, incremental loads, surrogate keys, data tests) and analyse it in **Power BI**.

## Architecture

```mermaid
flowchart LR
    A[DummyJSON REST API] -->|Python extract<br/>pagination + retry| B[JSON Lines<br/>local landing]
    B -->|Databricks CLI| C[Unity Catalog Volume]
    C -->|dbt: read_files<br/>incremental by file| D[Bronze]
    D -->|dbt: clean + dedup| E[Silver]
    E -->|dbt snapshot| F[SCD2 history]
    E --> G[Gold: star schema]
    F --> G
    G -->|Import mode| H[Power BI]
```

| Layer | Tool | What happens |
|---|---|---|
| Extract | Python (`requests`) | Paginated API calls with retry/backoff; sensitive user fields dropped; one timestamped file per run |
| Landing | Databricks CLI → UC Volume | Raw JSON Lines files, never overwritten |
| Bronze | dbt incremental (`read_files`) | Loads only files not yet ingested; keeps every extract with `_source_file`, `_ingested_at` |
| Silver | dbt tables | Typed, renamed, latest version per business key, order lines exploded with `posexplode` |
| Snapshot | dbt snapshot (`check` strategy) | Change history for customers and products |
| Gold | dbt | Star schema with surrogate keys, PK/FK constraints declared in Unity Catalog |
| BI | Power BI Desktop | Semantic model, DAX measures, 3 report pages |

## Star schema

![ERD](docs/erd_star_schema.png)

**Grain of `fact_sales`:** one row per order line (`order_id` × `line_number`).

| Table | Type | Surrogate key | Load strategy |
|---|---|---|---|
| `dim_date` | Dimension | `date_sk` = yyyymmdd | Generated (2025–2027) |
| `dim_store` | Dimension | hash(`store_id`) | **SCD Type 1** — incremental merge from a dbt seed |
| `dim_customer` | Dimension | hash(`customer_id`, `valid_from`) | **SCD Type 2** — dbt snapshot |
| `dim_product` | Dimension | hash(`product_id`, `valid_from`) | **SCD Type 2** — dbt snapshot |
| `fact_sales` | Fact | hash(`order_id`, `line_number`) | **Incremental merge** with watermark |

Every dimension has an *unknown member* (`'-1'`) so fact rows never get lost on lookup
(except `dim_date`, kept gap-free for Power BI's date table).

## Key design decisions

- **Fact rows lock the dimension version current at load time.** `merge_update_columns` only
  updates measures, never surrogate keys — so old orders keep the old customer city after an
  address change, new orders get the new one.
- **Snapshot `check` strategy, not `timestamp`.** The API has no reliable `updated_at`; the extract
  timestamp changes on every run and would create false versions.
- **Grain chosen from data, not assumptions.** The first design used `order_id × product_id`;
  a `unique` test caught 12 orders containing the same product on two lines, so the grain was
  moved to order line.
- **PK/FK constraints managed by dbt hooks** (`on-run-start` / `on-run-end`) so rebuilding tables
  never conflicts with informational constraints.
- **Business logic lives in the warehouse, not the report** — e.g. customer age groups are built
  in `dim_customer`, so every BI tool shares one definition.

## Data quality

29 dbt data tests run on every `dbt build`, including:

- `unique` / `not_null` on every surrogate key
- `relationships` from every fact foreign key to its dimension
- `assert_one_current_version` — no business key has two current SCD2 versions
- `assert_fact_matches_silver` — row count and revenue reconciliation between Silver and Gold

Power BI totals were reconciled against SQL month by month (213 orders, $3,471,814.47).

## Proven incremental + SCD behaviour

A second extract with simulated changes (`--simulate-changes`): 3 product price increases,
2 customer address changes, 5 new orders.

| Check | Result |
|---|---|
| Bronze | 2 files per entity, old files not re-ingested |
| `dim_product` | Product 1: $9.99 → $10.99, old version closed |
| `dim_customer` | Customer 1: Phoenix → Ho Chi Minh City, new surrogate key |
| `fact_sales` | Order 1 still linked to *Phoenix*; new orders 1001–1005 linked to *Ho Chi Minh City* |

## Lineage

![dbt lineage](docs/dbt_lineage.png)

## Power BI report

### Sales Overview
![Sales Overview](docs/pbi_sales_overview.png)

### Product Analysis
![Product Analysis](docs/pbi_product_analysis.png)

### Customer & Store
![Customer & Store](docs/pbi_customer_store.png)

**Insights**

- `vehicle` generates roughly half of total revenue with few units sold — revenue is highly concentrated.
- Customers aged 25–34 account for the majority of revenue.
- Ho Chi Minh City has the highest average order value; Ha Noi gives the highest discount rate (12.85%).

## How to run

```powershell
# 1. Python environment
pip install -r requirements.txt

# 2. Extract from the API and upload to the Volume
python extract/extract_dummyjson.py
.\scripts\upload_to_volume.ps1

# 3. Build the warehouse
cd retail_dbt
copy profiles.example.yml profiles.yml   # then fill in your SQL warehouse details
dbt deps
dbt build

# 4. Lineage docs
dbt docs generate
dbt docs serve
```

Open `powerbi/retail_sales.pbix` and refresh (Databricks connector, Import mode).

## Project structure

```
retail_dw_databricks/
├── extract/               # Python extractor (DummyJSON API -> JSON Lines)
├── scripts/               # Upload to Databricks Volume
├── retail_dbt/
│   ├── models/bronze/     # read_files, incremental by file
│   ├── models/silver/     # clean, dedup, explode order lines
│   ├── models/gold/       # dim_* and fact_sales
│   ├── snapshots/         # SCD2 history
│   ├── seeds/             # stores.csv
│   ├── macros/            # PK/FK constraint hooks
│   └── tests/             # singular data tests
├── powerbi/               # retail_sales.pbix
└── docs/                  # ERD, lineage and report screenshots
```

## Limitations

- DummyJSON has no order dates or stores: `order_date` and `store_id` are **simulated**
  deterministically from `order_id`; stores come from a dbt seed.
- The API only supports full extracts, so incremental logic starts at the Bronze layer.
- Fact rows bind to the dimension version current at load time; a `--full-refresh` of
  `fact_sales` would re-link history to current versions. Point-in-time joins on
  `valid_from`/`valid_to` are planned as the next improvement.

## Tech stack

Python · Databricks Free Edition (Unity Catalog, SQL Warehouse, Volumes) · dbt Core + dbt-databricks ·
dbt_utils · Delta Lake · Power BI Desktop · Git
