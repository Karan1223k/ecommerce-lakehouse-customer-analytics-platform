# E-commerce Lakehouse and Customer Analytics Platform

An end-to-end data platform built on the REES46 multi-category store dataset: about 110M view, cart and purchase events from October and November 2019.
Raw shopper clicks go in, and trusted business answers come out: **daily KPIs, where shoppers drop out between viewing and buying, and which customers are worth retaining.**

> 🚧 Work in progress. See [`docs/PHASES.md`](docs/PHASES.md) for current status.

## Architecture (planned)

```
Daily CSV files ──► Databricks Volume ──► Bronze (Auto Loader) ──► Silver (MERGE, quality checks)
                                                                    │
                                                                    ▼
                         Gold star schema + marts (dbt) ──► Snowflake finance marts (dbt, optional)
                                     │                                │
                                     ▼                                ▼
                       Analysis notebooks + Tableau Public    Reconciliation check
                                     │
                                     ▼
                         Airflow orchestrates all of it · Slack alerts and daily KPI report
```

## Tech stack (all free)
Databricks Free Edition · Delta Lake · PySpark · dbt Core · Snowflake (trial) · Airflow (Docker) · DuckDB · Tableau Public · Excel for the web · GitHub Actions · Slack

## Repository structure

```
.
├── .github/workflows/        CI: lint, unit tests, dbt build on a sample
├── airflow/                  Local Airflow (Docker Compose)
│   ├── dags/                 The ecom_daily DAG
│   ├── plugins/              Custom operators and sensors
│   └── include/              SQL and helper files the DAGs use
├── analysis/
│   ├── notebooks/            Profiling, funnel, cohorts, RFM, segmentation, Black Friday
│   └── figures/              Exported charts
├── bi/
│   ├── tableau/              Tableau Public workbook and link
│   ├── excel/                Segment summary and what-if workbook
│   └── exports/              Parquet/CSV extracts that feed BI (gitignored)
├── data/                     Local data (gitignored)
│   ├── raw/                  Monthly CSVs from Kaggle
│   ├── daily/                Daily files and manifest
│   └── sample/               2% development sample
├── databricks/
│   ├── notebooks/            Bronze, silver and time-travel notebooks
│   ├── sql/                  Catalog setup and CHECK constraints
│   └── jobs/                 Job definitions
├── dbt/
│   ├── lakehouse/            Gold star schema and marts (dbt-databricks)
│   └── finance/              Finance marts (dbt-snowflake)
├── docs/
│   ├── PHASES.md             Phase plan and status
│   ├── DECISIONS.md          Design decisions and the reasons for them
│   ├── setup/                Account and free-tier notes
│   ├── images/               Diagrams and screenshots
│   └── evidence/snowflake/   Proof of the Snowflake runs
├── reports/                  Stakeholder memo, KPI report templates
├── scripts/                  Command-line scripts: download, split, sample, upload a day
├── snowflake/sql/            Warehouse, stage, COPY INTO, reconciliation
├── src/ecom_lakehouse/       Python package (testable PySpark logic)
│   ├── bronze/
│   ├── silver/
│   ├── quality/
│   ├── export/
│   └── common/
└── tests/
    ├── unit/                 pytest on a local Spark session
    ├── integration/
    └── fixtures/             Small sample data for tests and CI
```

## Phases
| # | Phase |
|---|---|
| 0 | Project structure |
| 1 | Environment and accounts |
| 2 | Raw data and daily files |
| 3 | Landing zone (simulated daily arrival) |
| 4 | Bronze layer |
| 5 | Silver layer |
| 6 | Data quality framework |
| 7 | Gold star schema with dbt |
| 8 | Airflow orchestration |
| 9 | Snowflake finance add-on |
| 10 | Full-data production run |
| 11 | Analysis |
| 12 | BI and stakeholder communication |
| 13 | Engineering polish and release |

Details and checklists for each phase are in [`docs/PHASES.md`](docs/PHASES.md).

## Data
[eCommerce behavior data from multi category store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) (REES46 / Open CDP). The data isn't committed to this repo; `scripts/download_data.py` downloads it.
