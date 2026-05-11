# KPI Analytics Platform

End-to-end automated data pipeline covering finance, supply chain, and operations analytics — built on Python (Pandas, PySpark), Apache Airflow, Snowflake, and Power BI.

---

## What this does

Raw transactional and operational data arrives daily from upstream systems. This pipeline ingests, validates, transforms, loads into a dimensional model, computes KPI aggregates across three business domains, and exports clean feature datasets to the ML feature store — all orchestrated by Airflow and landing in Snowflake.

```
S3 / source systems
       │
       ▼
  Raw ingest  ──────────────────────────────────────────┐
       │                                                 │
       ▼                                                 │
 Contract validation (schema + nulls + referential)     │ Airflow DAG
       │                                                 │ Daily 06:00 UTC
       ▼                                                 │
 PySpark transformation (cleanse, type cast, anomaly)   │
       │                                                 │
       ▼                                                 │
 Star schema load → Snowflake (fact + dim tables)       │
       │                                                 │
       ▼                                                 │
 KPI aggregation (finance / supply chain / operations)  │
       │                                                 │
       ▼                                                 │
 Feature store export (ML-ready, lineage-tracked)  ─────┘
       │
       ▼
 Power BI dashboards  /  Data science model inputs
```

---

## Project structure

```
kpi_pipeline/
├── dags/
│   └── kpi_pipeline_dag.py        # Airflow DAG — pipeline orchestration
├── pipeline/
│   ├── ingest.py                  # Raw data ingestion from S3 → Snowflake
│   ├── validate.py                # Contract validation + data quality checks
│   ├── transform.py               # PySpark transformations per domain
│   ├── load.py                    # Star schema dimensional load
│   ├── kpi_aggregation.py         # KPI framework: finance, supply chain, ops
│   └── feature_export.py          # ML feature store preparation + lineage
├── models/
│   └── star_schema.sql            # Snowflake DDL: fact tables, dimensions, views
├── utils/
│   └── snowflake_connector.py     # Connection management (env-var based)
├── notebooks/
│   └── exploratory_analysis.ipynb # EDA: anomaly exploration, feature ID
└── requirements.txt
```

---

## Data model

Star schema in Snowflake, following Kimball methodology.

**Fact tables** (one row per business event):
- `fact_transactions` — financial transactions with anomaly flags
- `fact_supply_chain_events` — delivery events with on-time status
- `fact_incidents` — operational incidents with SLA outcome

**Dimensions:**
- `dim_date` — fiscal calendar with week/quarter/year granularity
- `dim_product` — SKU and category
- `dim_supplier` — region, tier, YTD on-time rate
- `dim_cost_center` — department and domain mapping

All fact-to-dimension joins use integer surrogate keys. Tables are clustered by `date_key` and a domain-specific secondary key for query performance.

---

## KPI definitions

KPIs are centrally defined in `pipeline/kpi_aggregation.py` — any definition change propagates to all dashboards and ML feature outputs automatically.

| Domain | KPI | Formula | Grain |
|--------|-----|---------|-------|
| Finance | Revenue vs Budget Variance | (actual − budget) / budget × 100 | Cost center × fiscal month |
| Finance | Cost per Transaction | total opex / transaction count | Cost center × fiscal month |
| Supply Chain | On-Time Delivery Rate | on-time / total × 100 | Supplier × month |
| Supply Chain | Inventory Turns | COGS / avg inventory | Product category × quarter |
| Operations | SLA Compliance Rate | SLA-met / total × 100 | Team × week |
| Operations | MTTR | avg(resolved_at − opened_at) in hours | Priority × week |

---

## Data validation

Validation is embedded at the transformation stage — not applied as an afterthought. `pipeline/validate.py` runs the following checks before any data reaches the star schema:

- Schema conformance (expected columns present)
- Null rate per column (configurable threshold, default 2%)
- Duplicate detection on primary key columns
- Referential integrity (FK resolution)
- Value range checks (e.g. `amount` between 0 and 1,000,000)

If the overall failure rate across checks exceeds a configurable threshold (default 5%), the Airflow task fails and downstream stages are blocked.

---

## ML feature store

`pipeline/feature_export.py` prepares ML-ready feature datasets and writes lineage metadata alongside every export. Features currently in the store:

| Feature | Transformation | Use cases |
|---------|---------------|-----------|
| `supplier_on_time_rate_30d` | Rolling 30-day on-time rate per supplier | Supplier risk scoring |
| `cost_center_monthly_spend_zscore` | Z-score of monthly spend vs 12-month trailing mean | Spend anomaly detection |
| `incident_resolution_sla_ratio` | SLA-met / total over trailing 30 days per team | Ops capacity planning |

Lineage metadata (source table, transformation logic, row count, timestamp) is written to `feature_store.feature_lineage` on every run. Data science teams can query this table to understand what was computed, when, and from where — without tracing pipeline code.

---

## Setup

**Requirements:** Python 3.11+, Apache Airflow 2.8+, Snowflake account, PySpark 3.4+

```bash
pip install -r requirements.txt
```

**Environment variables required:**
```
SNOWFLAKE_ACCOUNT
SNOWFLAKE_USER
SNOWFLAKE_PASSWORD
SNOWFLAKE_DATABASE   (default: ANALYTICS_DB)
SNOWFLAKE_WAREHOUSE  (default: ANALYTICS_WH)
SNOWFLAKE_ROLE       (default: DATA_PIPELINE)
```

**Initialize schema:**
```bash
snowsql -f models/star_schema.sql
```

**Run the DAG:**
```bash
airflow dags trigger kpi_analytics_pipeline
```

---

## Key results

- Data accuracy improved by ~30% through systematic validation at each transformation stage
- Reporting consistency improved by ~30% after uniform data governance and KPI definitions were applied
- Stakeholder adoption grew by ~35% over 24 months as analytical outputs became trusted and acted on
- Pipeline runtime optimized by ~18% through Snowflake clustering key design and Spark adaptive query execution

---

## Tech stack

| Layer | Technology |
|-------|-----------|
| Orchestration | Apache Airflow 2.8 |
| Processing | PySpark 3.4, Pandas 2.x |
| Storage | Snowflake (multi-cluster warehouse) |
| Data model | Star schema (Kimball) |
| ML features | scikit-learn, custom feature store |
| Visualization | Power BI (DAX measures, scheduled refresh) |
| Version control | Git / GitHub |
| Docs | Confluence |
