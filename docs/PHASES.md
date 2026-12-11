# Project Phases

The project is built in 14 phases (0–13), strictly in order. A phase is finished only when every
item in its **Done when** list is ticked. Each finished phase is committed, pushed and tagged
`phase-N`, and the next phase starts only after it has been approved.

**Cost rule:** everything is free. Never enter a credit card and never click "Upgrade".

## Status tracker

| # | Phase | Status |
|---|---|---|
| 0 | Project structure | ✅ Done |
| 1 | Environment and accounts | ✅ Done |
| 2 | Raw data and daily files | ✅ Done |
| 3 | Landing zone (simulated daily arrival) | ✅ Done |
| 4 | Bronze layer | ✅ Done |
| 5 | Silver layer | ⚪ Not started |
| 6 | Data quality framework | ⚪ Not started |
| 7 | Gold star schema with dbt | ⚪ Not started |
| 8 | Airflow orchestration | ⚪ Not started |
| 9 | Snowflake finance add-on | ⚪ Not started |
| 10 | Full-data production run | ⚪ Not started |
| 11 | Analysis | ⚪ Not started |
| 12 | BI and stakeholder communication | ⚪ Not started |
| 13 | Engineering polish and release | ⚪ Not started |

Legend: ⚪ Not started · 🟡 In progress · ✅ Done

---

## Phase 0: Project structure
**Goal:** an organised, empty repo with the plan written down.

**Tasks**
- [x] Create the folder structure (see the README).
- [x] Write the phase plan (this file) and the decisions log (`docs/DECISIONS.md`).
- [x] Write the README, `.gitignore` and `.env.example`.
- [x] Push the first commit to GitHub.

**Done when:** the structure and docs are on GitHub.

---

## Phase 1: Environment and accounts
**Goal:** local tools work and the free accounts are ready.

**Tasks**
- [x] Set up the local tools: Python 3.12 with `uv` (matches Databricks serverless), Java 17 (for local PySpark), Docker Desktop.
- [x] Add `pyproject.toml` (PySpark 4.2 + Delta 4.4.1) and a `Makefile` (`make setup`, `make check-env`, `make spark-check`, `make db-check`, …).
- [x] Create a Kaggle account and an API token (`KAGGLE_API_TOKEN`), and confirm the dataset is visible.
- [x] Create a Databricks Free Edition account and a personal access token.
- [x] Check the Free Edition limits and record them in `docs/setup/free_tier_limits.md`.
- [x] Write the setup steps in `docs/setup/accounts.md`.

**Done when:** `make setup` works, a local Spark session starts, and the Databricks token works from Python. ✅

---

## Phase 2: Raw data and daily files
**Goal:** turn the two monthly CSVs into 61 daily files plus a development sample.

**Tasks**
- [x] `scripts/download_data.py`: download REES46 (October and November 2019) with the Kaggle API into `data/raw/`.
- [x] `scripts/split_daily.py`: stream the CSVs into `data/daily/events_YYYY-MM-DD.csv.gz`, copying each line byte for byte.
- [x] Write a manifest file (`data/daily/manifest.csv`) with each day's row count, size and SHA-256.
- [x] `scripts/make_sample.py`: a 2% sample **by hashing user_id** into `data/sample/`.
- [x] Profiling notebook (`analysis/notebooks/00_profiling.ipynb`): nulls, prices, duplicates, sessions, price changes, timestamps, rows per day.
- [x] Record the findings in `docs/DECISIONS.md` (D17 revised, D26–D31 added).

**Results**
- 109,950,743 rows over 61 days, an exact match with the source. The split took 2.2 minutes.
- Sample: 2,201,551 rows (2.00%).
- Main findings: Nov 15 is a purchase-tracking outage, the mid-November sale is the biggest spike, and 39.4% of products change price.

**Done when:** there are 61 daily files, the manifest total matches the source row count, the sample exists, and the profiling findings are logged. ✅

---

## Phase 3: Landing zone (simulated daily arrival)
**Goal:** drop one day of data at a time into Databricks storage.

**Tasks**
- [x] `databricks/sql/00_setup.sql`: catalog `ecom`; schemas `landing`, `bronze`, `silver`, `gold`, `quality` and `ops`; Volumes `landing.raw_events`, `landing.control` and `ops.checkpoints` (`make db-setup`).
- [x] `scripts/run_sql.py`: runs any SQL file on the SQL warehouse, one statement at a time.
- [x] `scripts/upload_day.py --date | --start/--end [--mode sample|full] [--force]` (`make upload DATE=...`).
- [x] Idempotent delivery: a JSON receipt with the sha256 is written after the file size is verified, and a repeat delivery is skipped.
- [x] Unit tests for paths and the upload decision (`tests/unit/test_landing.py`).

**Results**
- Sample day uploaded in 11.5 s and skipped on rerun in 2.9 s. `--force` replaced it.
- Full-size day (1,244,245 rows, 51.5 MB) uploaded in 29.7 s.

**Done when:** one day uploads from the command line, and running the upload again changes nothing. ✅

---

## Phase 4: Bronze layer
**Goal:** raw events land in Delta, loaded incrementally and with nothing lost.

**Tasks**
- [x] `src/ecom_lakehouse/bronze/ingest.py`: typed schema, Auto Loader stream, metadata columns, `run_bronze()`.
- [x] `databricks/notebooks/01_bronze_autoloader.py`: a thin notebook that calls the package. Auto Loader with `trigger(availableNow=True)` and `_rescued_data`.
- [x] Metadata columns: `_source_file`, `_file_modified_at`, `_batch_date` and `_ingested_at`.
- [x] Checkpoint in the `ecom.ops.checkpoints` Volume, one per mode.
- [x] `databricks/notebooks/02_bronze_rescued_data_demo.py`: a deliberately broken file shows that bad values are rescued.
- [x] Deployment: `scripts/deploy_databricks.py` (code + notebooks + jobs from `databricks/jobs/*.json`) and `scripts/run_job.py`.
- [x] Unit tests for parsing and metadata (`tests/unit/test_bronze.py`, local Spark).

**Results**
- First run: **72,412 rows from 3 sample days, matching the manifest exactly**, 0 rescued, 66 s on serverless.
- Rerun: **0 new rows** (27 s).
- Rescue demo: 5 of 5 rows kept. 3 broken values rescued (text price, text IDs, bad date format). An extra unnamed value is ignored (D38).
- 11 unit tests passing.

**Done when:** `bronze.events` holds 3 days, running again loads 0 new rows, and the rescued-data demo works. ✅

---

## Phase 5: Silver layer ✅
**Goal:** clean, deduplicated events and sessions that can be reloaded safely.

**Tasks**
- [x] Pure, testable transforms in `src/ecom_lakehouse/silver/transform.py`:
  - trim and lower-case text, DECIMAL price, UTC `event_date`
  - fill missing category codes and brands with `"unknown"`, and add `category_main`
  - build `event_id` as a null-safe sha256 of all source columns, then deduplicate on it
  - quarantine (with reasons) rows with a price of 0 or less or null, a null `user_session` (D17), missing keys, a bad event type or rescued data
- [x] Tables: `silver.events` (insert-only MERGE on `event_id`), `silver.events_quarantine`, `silver.sessions` and `ops.silver_batch_log` (reconciliation per day).
- [x] Liquid clustering on `(event_date, event_type)`.
- [x] `databricks/notebooks/04_time_travel_demo.py`: a simulated bad load, `DESCRIBE HISTORY`, `VERSION AS OF` and `RESTORE`.
- [x] pytest unit tests for every rule and the whole pipeline (21 tests, `tests/unit/test_silver.py`).
- [x] **Stress test:** Nov 16 (6.5M rows) through Bronze and Silver. See `docs/stress_test.md`.

**Done when:** reloading the same day leaves the row counts unchanged, the unit tests pass, the time-travel demo is recorded and the stress test is logged. ✅

**Results (sample, Oct 1–4):** 100,862 Bronze rows → 100,714 events + 53 duplicates + 95 quarantined (21,441 sessions), balanced every day. A rerun inserts 0 rows. Oct 4 updated 24 sessions that started on Oct 3.

---

## Phase 6: Data quality framework ✅
**Goal:** bad data stops the pipeline and sends an alert.

**Tasks**
- [x] Delta `CHECK` constraints on `silver.events` and `silver.sessions`, applied by Silver (`quality/constraints.py`, D51).
- [x] The table `quality.dq_results` (run_id, run_date, check_name, status, observed, expected, details).
- [x] Checks per day: receipt rows, Silver reconciliation, quarantine rate, unique `event_id`, events on their delivery day.
- [x] Volume anomaly check against the previous 7 normal days, **in total and per event type**. Thresholds come from a simulation on all 61 days: ±30% on full data, ±40% on the sample (D49). Known events only warn and are left out of the baseline (D47). Carts only warn (D48).
- [x] Slack alert helper (`src/ecom_lakehouse/common/alerts.py`), with the webhook kept in a Databricks secret (`make slack-secret`).
- [x] A quality gate that stops the run on any failure, and is retry-safe (D50).
- [x] `ecom_pipeline` job: Bronze → Silver → quality gate.
- [x] Bad-day demo (`ecom_dq_demo`), which fails on purpose.

**Done when:** a deliberately bad day fails the gate, writes to `dq_results` and sends a Slack alert. ✅ (the Slack step goes live once the webhook is added)

**Results:** all 61 sample days give 492 pass, **0 fail**, 29 warn (the Nov 15 outage was caught). The broken day was stopped by 3 failures. See `docs/data_quality.md`.

---

## Phase 7: Gold star schema with dbt
**Goal:** the dbt project `dbt/lakehouse` builds a tested star schema and the marts.

**Tasks**
- [ ] Staging models on the silver tables.
- [ ] A snapshot `snap_product` (SCD2 on price, brand and category), run once for each simulated day.
- [ ] Dimensions: `dim_date`, `dim_user`, `dim_category` and `dim_product`.
- [ ] Facts: `fct_events` and `fct_orders` (one order = one session with a purchase).
- [ ] Marts: `mart_daily_kpis`, `mart_funnel`, `mart_cohort_retention` and `mart_rfm`.
- [ ] Tests: unique, not_null, relationships and accepted_values, plus a custom `row_count_anomaly` test.
- [ ] A `ci` target on DuckDB, and generate `dbt docs`.

**Done when:** `dbt build` passes on the sample, and the docs show the full lineage.

---

## Phase 8: Airflow orchestration
**Goal:** one DAG runs a whole day from start to finish, and backfills work.

**Tasks**
- [ ] `airflow/docker-compose.yaml` (Airflow 3.x) with a custom image that includes dbt.
- [ ] The DAG `ecom_daily`: upload the day → wait for the file → Databricks job → quality gate → dbt snapshot and build → [Snowflake steps] → Slack KPI report.
- [ ] The `SNOWFLAKE_ENABLED` switch: when it's `false`, the Snowflake steps are skipped and everything else runs.
- [ ] Retries with backoff and Deadline Alerts.
- [ ] Backfill over 2019-10-01 to 2019-11-30 with `max_active_runs=1`.

**Done when:** the full backfill on the sample passes, and a deliberate failure produces a Slack alert.

---

## Phase 9: Snowflake finance add-on
**Goal:** the finance team's copy in Snowflake, proven to match Databricks.
**Start the 30-day Snowflake trial only at the beginning of this phase.**

**Tasks**
- [ ] `snowflake/sql/00_setup.sql`: an X-Small warehouse (auto-suspend after 60 s), the database `FINANCE`, a Parquet file format and an internal stage.
- [ ] Load: export the gold tables to Parquet in a Volume. Airflow downloads them, uploads them to the stage with `PUT`, then loads them with `COPY INTO`.
- [ ] The dbt project `dbt/finance`: `fin_daily_revenue`, `fin_revenue_by_category_month` and `fin_aov_trend`.
- [ ] Reconciliation of row counts and revenue per day (tolerance 0). A mismatch fails the DAG.
- [ ] Evidence, saved to `docs/evidence/snowflake/`: screenshots, a 1–2 minute screen recording, and the reconciliation results as CSV.

**Done when:** reconciliation passes for all 61 days, the evidence is saved, and `SNOWFLAKE_ENABLED=false` has been tested.

---

## Phase 10: Full-data production run
**Goal:** run the pipeline on all ~110M events.

**Tasks**
- [ ] Switch from the sample to the full data and rerun the backfill.
- [ ] Log each run's duration, rows processed, compute used and estimated paid-plan cost in `docs/cost_log.md`.
- [ ] Export the gold marts and user features to Parquet in `bi/exports/`.

**Done when:** all 61 days are processed and the cost log is complete.

---

## Phase 11: Analysis
**Goal:** answer the business questions. The notebooks run locally on the exported Parquet files using DuckDB and pandas.

**Tasks**
- [ ] `docs/kpi_dictionary.md`: definitions of conversion rate, active user, revenue, AOV and cart abandonment.
- [ ] `01_funnel.ipynb`: view → cart → purchase by category, brand and price band, plus cart abandonment.
- [ ] `02_cohorts.ipynb`: retention by week of first purchase.
- [ ] `03_rfm.ipynb`: RFM scores.
- [ ] `04_segmentation.ipynb`: K-means on RFM plus behaviour features, with k chosen by silhouette score and how easy the segments are to explain, and each segment given a business name.
- [ ] `05_sale_events.ipynb`: the mid-November sale (Nov 14–17) and Black Friday (Nov 29), each against a baseline of the same weekdays in the prior weeks.
- [ ] Save charts to `analysis/figures/`.

**Done when:** every notebook runs from top to bottom and ends with a "Findings" cell.

---

## Phase 12: BI and stakeholder communication
**Goal:** outputs a non-technical stakeholder can use.

**Tasks**
- [ ] A Tableau Public workbook with 4 pages (executive overview, funnel, cohort heatmap, segments), with its link in the README.
- [ ] An Excel workbook with a segment summary (pivot tables, XLOOKUP) and a what-if sheet for a retention campaign.
- [ ] `reports/stakeholder_memo.md`: 3 findings, 1 recommendation, the expected impact and the caveats, on one page.

**Done when:** the Tableau link is public, the workbook is committed and the memo fits on one page.

---

## Phase 13: Engineering polish and release
**Goal:** a repo a reviewer can trust in 5 minutes.

**Tasks**
- [ ] GitHub Actions: ruff, pytest, and `dbt build` on DuckDB with the sample.
- [ ] `docs/architecture.md` with a Mermaid diagram.
- [ ] Final README: problem, architecture, headline results, screenshots, how to run, links.
- [ ] Tag `v1.0.0`.

**Done when:** CI is green, the README is complete and `v1.0.0` is tagged. **The project is finished.**
