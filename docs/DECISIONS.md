# Decisions Log

Every design choice is recorded here with the reason behind it. New decisions are added at the bottom.

| # | Decision | Reason | Phase |
|---|---|---|---|
| D1 | Everything uses free tools. Nothing needs a credit card. | This is a portfolio project, so the cost must be $0. | 0 |
| D2 | Databricks Free Edition is the lakehouse, and a Unity Catalog Volume is the landing zone. | Free. Using Azure Blob storage could cost money. | 1 |
| D3 | dbt Core, not dbt Cloud. | Free and open source. | 1 |
| D4 | Airflow 3.x runs locally in Docker. | Free. Deadline Alerts replace the SLAs that Airflow 3 removed. | 8 |
| D5 | The Snowflake 30-day trial starts only in Phase 9. | So the trial can't expire before we use it. | 9 |
| D6 | Data reaches Snowflake by Volume → Airflow download → `PUT` to an internal stage → `COPY INTO`. | Snowflake can't read a Databricks Volume, and an external bucket could cost money. | 9 |
| D7 | A `SNOWFLAKE_ENABLED` switch controls the Snowflake steps. When it's off, those steps are skipped. | The pipeline keeps running after the trial ends. | 8 |
| D8 | Snowflake evidence (screenshots, a recording, reconciliation CSVs) is kept in `docs/evidence/snowflake/`. | Proof that the Snowflake part ran after the trial account is locked. | 9 |
| D9 | Tableau Public replaces Power BI. | Power BI Desktop only runs on Windows, and Tableau Public is free with a public link. | 12 |
| D10 | Excel for the web is used for the workbook, with Google Sheets as the fallback. | Free with a Microsoft account. | 12 |
| D11 | Slack incoming webhooks are used for alerts and reports. | Free and simpler to set up than email. | 6 |
| D12 | CI runs dbt on DuckDB with a sample. | No cloud secrets or free-tier compute used in CI. | 13 |
| D13 | Development uses a 2% sample chosen by a hash of `user_id`. | Saves compute while keeping each sampled user's full history together. | 2 |
| D14 | One order = one `user_session` that contains at least one purchase. | The dataset has no order ID. | 7 |
| D15 | `event_id` = a hash of all source columns, and rows with the same hash are removed as duplicates. | There is no event ID. Exact duplicate rows are treated as double-logging. | 5 |
| D16 | A price of 0 or less, or a null price, sends the row to quarantine. | Such a price is not a valid sale. | 5 |
| D17 | ~~An event with a null `user_session` gets a synthetic session.~~ **Revised after profiling:** rows with a null `user_session` are quarantined. | Profiling found only 12 such rows out of 110M, so building synthetic sessions isn't worth it. | 5 |
| D18 | `dim_product` is SCD2 on price, brand and category, and the snapshot runs once for each simulated day. | Lets us look up product attributes as they were at the time of an event. Revenue comes from the event's own price. | 7 |
| D19 | Row-count anomaly: a day more than 30% from the trailing 7-day average is flagged. At least 7 days of history are needed, and known events only produce a warning. | Black Friday would otherwise stop the pipeline. | 6 |
| D20 | Silver uses liquid clustering on `(event_date, event_type)`. | Most queries filter by date and funnel stage. Liquid clustering avoids the small-file problem of daily partitions. | 5 |
| D21 | The Black Friday baseline is the same weekdays in the 3 prior weeks. | The data ends on Nov 30, so there is no "after" period. | 11 |
| D22 | The analysis runs locally on exported Parquet files with DuckDB and pandas. | Free, reproducible, and uses no Databricks compute. | 11 |
| D23 | Run costs are logged as duration and compute used, plus an estimated cost on a paid plan. | Free compute costs $0, so an estimate is the only meaningful number. | 10 |
| D24 | Local Python is 3.12, with PySpark 4.2.0 and Delta 4.4.1. | Databricks serverless runs Python 3.12. This is the newest PySpark that Delta 4.4.1 supports. Pandas is pinned below 3 because PySpark doesn't fully support it yet. | 1 |
| D25 | The Databricks Python SDK is used instead of the Databricks CLI. | The SDK covers everything we need, and the CLI needed an extra Homebrew trust step. | 1 |
| D26 | A session is identified by `(user_id, user_session)`, not by `user_session` alone. | Profiling: 939 session IDs are shared by more than one user. | 5 |
| D27 | `silver.sessions` is updated with a MERGE that can change sessions from the previous day. | Profiling: 64,840 sessions cross midnight. | 5 |
| D28 | Row counts are also checked **per event type**, and Nov 15 is flagged as a known tracking outage. | Profiling: Nov 15 has 0 purchases but 5.7M views, which is a source-side outage. KPIs for that day are marked as unreliable. | 6 |
| D29 | The known events are the **mid-November sale (Nov 14–17)** and **Black Friday (Nov 29)**. The analysis compares both against a baseline. | Profiling: the mid-November sale is the real spike (up to 6.5M events/day against ~1.5M normally). Black Friday is a small bump. | 6, 11 |
| D30 | View → cart rates are compared within a period, not across October and November. | Profiling: cart volume changes in steps (~20k/day in early October, ~75k/day in November), which suggests a change in how carts were tracked. | 11 |
| D31 | The dev sample keeps users where `crc32(user_id) % 100 < 2`. | It's deterministic and fast. The result is 2,201,551 rows (2.00%). | 2 |
| D32 | The `ecom` catalog is created with SQL (`CREATE CATALOG`), which uses Free Edition's default storage. | The API call failed because the metastore has no storage root, but SQL works and keeps the setup scripted. | 3 |
| D33 | Each delivered day gets a **JSON receipt** (rows, bytes, sha256) in a separate `control` Volume, written only after the data file's size is verified. | The receipt is the "delivery complete" signal for Bronze and the Airflow sensor, so a half-uploaded file is never processed. Keeping receipts outside `raw_events` means Auto Loader never reads them. | 3 |
| D34 | Delivery is idempotent: if a receipt already has the same sha256, the upload is skipped. Changed content replaces the file. | Retries are always safe. A re-delivered file with new content is handled. | 3 |
| D35 | Sample and full data land in separate folders (`raw_events/sample/` and `raw_events/full/`). | The two never mix, and switching modes is just a path change. | 3 |
| D36 | Bronze enforces a typed schema (timestamps, 64-bit IDs, double price) and uses `_rescued_data` for values that don't fit. | Type problems are caught at the door without losing rows. The rescued JSON records the original value and the file it came from. | 4 |
| D37 | There is one Bronze table, `ecom.bronze.events`, fed by the active mode's folder. The full-data run (Phase 10) rebuilds it from scratch. | dbt and later layers always read the same table names. The checkpoint is per mode, so sample and full never share state. | 4 |
| D38 | Known limitation: an **extra, unnamed value at the end of a CSV row** is ignored by the CSV reader (the row itself is kept). | Seen in the rescue demo. It has no header name, so it can't be rescued. Profiling found no such rows in the real data. | 4 |
| D39 | Code is deployed to the workspace as files plus notebooks, and jobs are defined as JSON in `databricks/jobs/` (`make deploy`). | Logic stays in a tested Python package, notebooks stay thin, and jobs are version-controlled and reproducible. | 4 |
| D40 | Bronze uses liquid clustering on `_batch_date`. | Reprocessing and checks filter by delivery day. | 4 |
| D41 | Silver writes the cleaned batch to a **stage table** once, and every later step reads that table. | Serverless compute can't cache DataFrames, so without it Bronze would be read and cleaned 3–4 times per run. | 5 |
| D42 | The MERGE into `silver.events` is **insert-only** and joins on `event_date` as well as `event_id`. | A re-delivered or reprocessed event is never duplicated or overwritten. `event_date` lets liquid clustering skip files. | 5 |
| D43 | Sessions touched by a batch are **recomputed from `silver.events`**, not incremented. | Recomputing gives the same answer on every rerun (adding counts would double them). It also fixes visits that cross midnight. | 5 |
| D44 | `ops.silver_batch_log` records rows in, quarantined, duplicates and valid for each delivery day. Days not in the log are "pending". | Every row can be accounted for (in = valid + duplicates + quarantined), and the log drives incremental runs. | 5 |
| D45 | `event_id` is hashed **after** trimming and lower-casing, using microseconds since epoch for time and a `\N` marker for nulls. | "Apple " and "apple" count as the same event. The hash doesn't depend on the time zone, and null values can't collide. | 5 |
| D46 | Notebooks take a `suffix` parameter (for example `_stress`) that writes to separate tables and checkpoints. | Tests on full data never mix with the real tables and can be dropped afterwards. | 5 |
| D47 | The known events list (`quality/checks.py`) has the mid-November sale (Nov 14–17), Black Friday, the Nov 15 outage and **Nov 4 (National Unity Day, a Russian public holiday)**. Known days only warn and are **left out of the baseline**. | Nov 4 traffic was +32% on the full data, and REES46 is a Russian store. Leaving the sale out of the baseline stops Nov 18 looking like a crash. | 6 |
| D48 | The cart volume check only **warns**, never fails. | Cart tracking changes in steps (Oct 4, Oct 14, Oct 28, Nov 8, up to +359%), so a cart jump says more about tracking than about the business (D30). | 6 |
| D49 | The volume threshold is **±30% on full data and ±40% on the sample**. | Measured on all 61 days, excluding known events: the worst normal day is 27% on the full data and 35% on the 2% sample (few buyers make purchases noisy). Both thresholds give 0 false failures and still catch the outage. | 6 |
| D50 | The gate is **retry-safe**: a day only counts as checked after a run with no failures for it. | Serverless jobs retry a failed task automatically (a `max_retries: 0` setting isn't kept). The first version skipped "already checked" days, so a retry passed a failed day. That was found in testing and fixed. | 6 |
| D51 | Delta CHECK constraints are defined in code (`quality/constraints.py`) and applied idempotently whenever Silver creates its tables, instead of in a separate SQL file. | Every copy of the tables (real, stress, demo, local tests) gets the same constraints automatically. | 6 |
| D52 | Quarantine rate: over 1% warns, over 5% fails. | Normal days are ~0.1%, and the peak sale day was 0.66%. | 6 |
| D53 | Slack: the webhook is kept in `.env` and the Databricks secret scope `ecom`. Failures alert and stop the job, warnings send an info message, and a clean run is silent. With no webhook the message is printed, so the pipeline never breaks because of alerting. | No secrets in code, and no alert fatigue. | 6 |
| D54 | The bad-day demo uses separate `_dqdemo` tables and a `control/dqdemo` receipts folder. | The gate is proven on a realistic failure without touching real data. | 6 |

## Known caveats (stated in the memo)
- **Cohorts are left-censored.** Customers who bought before 2019-10-01 look like new customers.
- **The data covers only 2 months**, so retention curves are short.
- **The data ends on 2019-11-30**, so nothing after Black Friday can be measured.
- **Nov 15 has no purchases logged** (a source tracking outage), so revenue for that day is understated.
- **Cart tracking changes over time**, so view → cart rates aren't comparable between October and November.
- **Purchases on Nov 16–17 may include orders that should have been logged on Nov 15** (Nov 17 shows 185k purchases against ~25k normally).
