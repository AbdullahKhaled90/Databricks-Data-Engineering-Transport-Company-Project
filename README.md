# Data-Engineering-Trasnport-Company-Project

An end-to-end data engineering project that turns raw NYC taxi trips into governed, analytics-ready data on the **Databricks Data Intelligence Platform**.

The scenario: a transport company receives a new file of trip records every day. The goal is to land those files, clean and enrich them, model them for reporting, orchestrate the whole flow on a schedule, and expose the results to analysts and managers with the right level of access.

The project was built step by step alongside my preparation for the **Databricks Certified Data Engineer Associate** exam, so every feature on the exam guide is applied to one realistic use case instead of isolated examples.

![Dashboard](images/dashboard.png)

---

## Architecture

```mermaid
flowchart LR
    A[samples.nyctaxi.trips] -->|09_simulator<br/>one day per run| B[(Volume<br/>landing/trips/*.json)]
    B -->|Auto Loader / read_files| C[trips_bronze<br/>Streaming Table]
    Z[zip_zones<br/>lookup] --> D
    C -->|Expectations + typing + zone join| D[trips_silver<br/>Streaming Table]
    D --> E[zone_daily_gold<br/>Materialized View]
    D --> F[hourly_demand_gold<br/>Materialized View]
    E --> G[AI/BI Dashboard<br/>+ SQL Alert]
    F --> G
    E --> H[Secure dynamic view<br/>zone_daily_secure_vw]
```

**Orchestration:** a Lakeflow Job (`taxi_daily_job`) runs three tasks in order:

```
land_new_data (09_simulator)  ──►  taxi_pipeline (Lakeflow Declarative Pipeline)  ──►  quality_checks (18_pipeline_checks)
```

---

## Tech Stack

| Area | Tools |
|---|---|
| Storage & table format | Delta Lake, Unity Catalog Volumes |
| Processing | Spark SQL, PySpark, Structured Streaming |
| Ingestion | `COPY INTO`, Auto Loader (`cloudFiles`), `read_files` |
| Pipelines | Lakeflow Declarative Pipelines (SQL and Python) |
| Orchestration | Lakeflow Jobs |
| Governance | Unity Catalog (grants, dynamic views, row filters, column masks, ABAC) |
| Analytics | Databricks SQL, Serverless SQL Warehouse, AI/BI Dashboards, SQL Alerts |
| Compute | Serverless compute, all-purpose cluster (development only) |
| Version control | Databricks Git folders + GitHub |

---

## What Was Built

### 1. Lakehouse foundations with Delta Lake (`01` – `07`)
- Unity Catalog setup: catalog `demoworkspace`, schema `taxi`, and a managed **Volume** for landing raw files.
- Batch ingestion with CTAS, and the difference between `CREATE OR REPLACE` and append patterns.
- Data quality enforced at the table level with `NOT NULL` and `CHECK` constraints.
- **Time Travel** and `RESTORE` to recover from an accidental delete, using `DESCRIBE HISTORY` to find the right version.
- File layout optimization with `OPTIMIZE` and `ZORDER BY`.
- **Deep clone** for an independent backup and **shallow clone** for a cheap test copy.
- Permanent views vs. temporary views and their scope.

### 2. ETL with Spark SQL and PySpark (`08` – `13`)
- A **data simulator** (`09_simulator`) that behaves like an external source system: every run writes one day of trips as JSON into the landing Volume.
- Querying files directly, capturing the source file with `_metadata.file_path`, and writing results to Delta tables.
- Nested data with `struct`, `collect_list`, `collect_set`, higher-order functions, and a SQL **UDF** that classifies trips by distance.
- Enrichment by joining trips to a ZIP-to-zone lookup table.

### 3. Incremental processing (`14` – `17`)
- Structured Streaming fundamentals: triggers (`availableNow`, `processingTime`), output modes, and checkpoints.
- Idempotent file ingestion with `COPY INTO`.
- A **Bronze** layer built with **Auto Loader**, including schema tracking and schema evolution.
- **Silver** (typed, cleaned, enriched) and **Gold** (aggregated) layers built as streaming tables, following the Medallion Architecture.

### 4. Production pipeline and orchestration
The same Medallion flow rebuilt declaratively as a **Lakeflow Declarative Pipeline** in schema `taxi_ldp`:

| File | Object | Type |
|---|---|---|
| `01_bronze.sql` | `trips_bronze` | Streaming table fed by `STREAM read_files` |
| `02_silver.sql` | `trips_silver` | Streaming table with expectations |
| `03_gold.sql` | `zone_daily_gold`, `hourly_demand_gold` | Materialized views |
| `02_silver_python.py` | `trips_silver` | Same Silver logic in Python (`expect_all_or_drop`) |

**Data quality expectations on Silver:**

| Rule | Action on violation |
|---|---|
| `fare_amount > 0` | Drop row |
| `trip_distance > 0` | Drop row |
| `pickup_time IS NOT NULL` | Fail update |
| `dropoff_time > pickup_time` | Warn (keep and log) |
| `pickup_zone <> 'Unknown'` | Warn (keep and log) |

The pipeline is parameterized through pipeline configuration (`${landing_path}`) instead of hard-coded paths, and was tested with both incremental refreshes and full refreshes.

**Lakeflow Job `taxi_daily_job`:**
- Three dependent tasks on serverless compute.
- Automatic retry on the pipeline task and an email notification on failure.
- Daily schedule (Asia/Riyadh), a file-arrival trigger experiment, and **Repair run** to re-run only failed tasks.
- `18_pipeline_checks` acts as a quality gate: it validates row counts and business rules and fails the job if something is wrong.

### 5. Governance, analytics and access control (`19_governance`)
- **Groups and least privilege:** `taxi_analysts` get `SELECT` on Gold objects only, while `taxi_managers` get `SELECT` on the whole schema through privilege inheritance.
- **Dynamic view** `zone_daily_secure_vw`: revenue is visible only to members of `taxi_managers` (`is_account_group_member`).
- **Row filter** that hides trips with unknown zones and a **column mask** that hides internal file paths, both attached directly to the table so no query path can bypass them.
- **Attribute-based access control (ABAC):** a governed tag (`data_class = internal`) plus a schema-level policy that masks every tagged column automatically, including future tables.
- **Predictive optimization** enabled at the schema level for automatic `OPTIMIZE`, `VACUUM` and `ANALYZE`.
- **Databricks SQL:** saved queries, an **AI/BI dashboard** published with individual data permissions so each viewer sees only what Unity Catalog allows, and a **SQL alert** that fires when the share of trips with an unknown zone crosses a threshold.

---

## Repository Structure

```
.
├── 01_setup … 07_views            # Delta Lake foundations
├── 08_explore_pyspark … 13_joins  # ETL with Spark SQL and PySpark
├── 09_simulator                   # Writes one day of trips per run to the landing Volume
├── 14_streaming_basics … 17_silver_gold   # Incremental processing
├── taxi_pipeline/                 # Lakeflow Declarative Pipeline source files
│   ├── 01_bronze.sql
│   ├── 02_silver.sql
│   ├── 02_silver_python.py
│   └── 03_gold.sql
├── 18_pipeline_checks             # Quality gate task used by the job
├── 19_governance                  # Grants, secure view, row filter, column mask, ABAC
├── queries/                       # Saved Databricks SQL queries
├── dashboards/                    # AI/BI dashboard definition
└── images/                        # Screenshots used in this README
```

---

## How to Run

1. Clone this repository into a **Databricks Git folder** in a Unity Catalog–enabled workspace.
2. Run `01_setup` to create the schema and the landing Volume.
3. Run `09_simulator` once per simulated day to land new JSON files.
4. Create a pipeline pointing to the files in `taxi_pipeline/`, with:
   - Default catalog `demoworkspace`, default schema `taxi_ldp`
   - Configuration `landing_path = /Volumes/demoworkspace/taxi/landing/trips`
   - Serverless compute, triggered mode
5. Create a job with the three tasks above, or run the pipeline manually.
6. Run `19_governance` to apply permissions and fine-grained access control.

> Catalog and schema names match my workspace. Replace `demoworkspace` with your own catalog name.

---

## Key Takeaways

- Choosing the right tool for each layer: Auto Loader for files, streaming tables for incremental data, materialized views for aggregates.
- Moving data quality from ad-hoc checks to declarative expectations with clear actions (warn, drop, fail).
- Treating serverless compute as the default for jobs and SQL, and keeping all-purpose clusters for interactive development only.
- Designing access with layers: object privileges, secure views, table-level row filters and column masks, and tag-based policies that scale.

---

## Author

**Abdullah Alahmri** — Data Engineer based in Riyadh, Saudi Arabia

[LinkedIn](https://www.linkedin.com/in/your-profile)
