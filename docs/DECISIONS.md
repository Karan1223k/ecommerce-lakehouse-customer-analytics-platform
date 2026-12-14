# Decisions

Every design choice I made, and why. New ones go at the bottom. When I changed my mind after seeing the data, the old decision stays in with a note, so the history is visible.

| # | Decision | Reason | Phase |
|---|---|---|---|
| D1 | Everything uses free tools. Nothing needs a credit card. | This is a portfolio project, so the cost must be $0. | 0 |
| D2 | Databricks Free Edition is the lakehouse, and a Unity Catalog Volume is the landing zone. | Free. Using Azure Blob storage could cost money. | 1 |
| D3 | dbt Core, not dbt Cloud. | Free and open source. | 1 |
| D4 | Airflow 3.x runs locally in Docker. | Free. Deadline Alerts replace the SLAs that Airflow 3 removed. | 8 |
| D5 | The Snowflake 30-day trial starts only in Phase 9. | So the trial can't expire before we use it. | 9 |
| D6 | Data reaches Snowflake by Volume → Airflow download → `PUT` to an internal stage → `COPY INTO`. | Snowflake can't read a Databricks Volume, and an external bucket could cost money. | 9 |
| D7 | A `SNOWFLAKE_ENABLED` switch controls the Snowflake steps. When it's off, those steps are skipped. | The pipeline keeps running after the trial ends. | 8 |
| D8 | Proof of the Snowflake runs (screenshots and the reconciliation numbers) goes straight into the README. | Shows the Snowflake part really ran, even after the trial account is locked. | 9 |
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
| D55 | dbt Core 1.12 with dbt-databricks 1.13 and dbt-duckdb 1.11. The `databricks-sdk` pin is relaxed to `>=0.100` (it resolves to 0.157). | The current dbt-databricks needs an SDK below 0.158. Everything our scripts use exists in that version, and every script was rechecked after the change. | 7 |
| D56 | `profiles.yml` is committed. It contains only `env_var()` calls, and `make dbt-*` loads `.env`. | Anyone can run the project after filling in `.env`, and no secret is ever in git. | 7 |
| D57 | Schemas: `staging` (views and intermediate models), `snapshots` (SCD2) and `gold` (dimensions, facts, marts, seed). A custom `generate_schema_name` uses these names as is. | Clean, readable names in Unity Catalog instead of dbt's default `gold_staging`. | 7 |
| D58 | Cross-database macros (`surrogate_key`, `day_of_week_iso`, `day_name`, `safe_divide`, plus dbt's `dateadd`/`datediff`/`date_trunc`/`split_part`) keep one set of SQL for Databricks and DuckDB. | The CI target tests the real models, not a copy. | 7 |
| D59 | The SCD2 snapshot query is written **inline** with `var('as_of')` and replayed once per simulated day. It uses the check strategy with `updated_at = state_date`. | The first version read from a view, and the view had the date frozen into it, so every replay saw all 61 days. This was caught by checking the validity dates after two days. The inline query applies the date on each run, and versions start on the day the change was seen. | 7 |
| D60 | Product versions are **daily**. Changes within a day aren't separate versions, and revenue uses the event's own price. | On the 2% sample, 87.6% of events match their version's price exactly (93.6% on the small CI slice). The rest are prices that changed during the day. | 7 |
| D61 | The first version of each product has `valid_from = 1900-01-01`. | Events before a product's first snapshot still find a version (0 events without a product version). | 7 |
| D62 | `order_date` = the UTC `event_date` from Silver, never a cast of the timestamp. DuckDB sessions are pinned to UTC. | The CI run found an order dated 2019-12-01: the laptop's time zone (UTC+5:30) had moved late-evening UTC orders into the next day. | 7 |
| D63 | RFM: R and M are quintiles, and F uses fixed bands (1, 2, 3, 4, 5+ orders). There are 8 named segments. | Most buyers have one order, so quintiles on F would split equal values at random. | 7 |
| D64 | `mart_funnel` adds `category_main = 'ALL'` rows. | Distinct visits can't be added up across categories, so the overall funnel is computed separately. | 7 |
| D65 | Cohorts are **weekly**, by the week of the first order. | With only 2 months of data, monthly cohorts would give 2 points. | 7 |
| D66 | The CI fixtures are every 20th sampled user with their full history (113,631 events, 7.7 MB of Parquet) in `tests/fixtures`. | It's real data, so sessions, orders and cohorts stay complete, and it's small enough for git and fast in CI. | 7 |
| D67 | `fct_events` is incremental (new Silver rows by `loaded_at`, MERGE on `event_id`) and liquid clustered on `(event_date, event_type)`. | Daily runs only process the new day, and the largest table stays fast to filter. | 7 |
| D68 | Airflow 3.4 runs locally in Docker (LocalExecutor + Postgres), with dbt installed in its own virtualenv inside the image. | Free, and close to how a small team would run it. dbt and Airflow pin different versions of the same libraries, so keeping them apart avoids a dependency fight. | 8 |
| D69 | One DAG, `ecom_daily`, per day: deliver the file, wait for its receipt, run the Databricks job (Bronze, Silver, gate), dbt build, Snowflake steps, Slack KPI message. | Each step only starts once the one before it is really done, and a failed quality gate stops the day before dbt touches Gold. | 8 |
| D70 | The DAG calls the existing `ecom_pipeline` job by name instead of rebuilding its steps as separate Airflow tasks. | The Databricks job already handles Bronze to gate in one go, and calling it by name means a redeploy (new job id) doesn't break Airflow. | 8 |
| D71 | `max_active_runs=1`, and history is replayed with `airflow backfill create`. | Days depend on each other (sessions over midnight, product history), so they have to run in order. | 8 |
| D72 | Retries: 2 per task with exponential backoff (1 min, up to 10), but only 1 for the Databricks job. A Slack message on every task failure, and a 45 minute Deadline Alert per run. | Network blips fix themselves on retry. A failed quality gate won't, so retrying it a lot just delays the alert. The deadline catches runs that hang without failing. | 8 |
| D73 | The dbt task skips the snapshot if it already has versions from after the day being run. | Rerunning an old day on top of a newer snapshot would record old prices as new changes and mess up the history. | 8 |
| D74 | `SNOWFLAKE_ENABLED` switch via a ShortCircuitOperator that only skips the Snowflake branch; the KPI message uses `none_failed` so it still runs. | The Snowflake trial ends after 30 days and the pipeline has to keep working without it. | 8 |
| D75 | Proved the DAG by wiping the sample's tables on Databricks, replaying all 61 days through Airflow and comparing a fingerprint (row counts and totals for every table) with what was built by hand before. | Running it on top of finished tables would mostly skip work and prove nothing. Same numbers from an empty start means the orchestration is right. | 8 |

## Known caveats (stated in the memo)
- **Cohorts are left-censored.** Customers who bought before 2019-10-01 look like new customers.
- **The data covers only 2 months**, so retention curves are short.
- **The data ends on 2019-11-30**, so nothing after Black Friday can be measured.
- **Nov 15 has no purchases logged** (a source tracking outage), so revenue for that day is understated.
- **Cart tracking changes over time**, so view → cart rates aren't comparable between October and November.
- **Purchases on Nov 16–17 may include orders that should have been logged on Nov 15** (Nov 17 shows 185k purchases against ~25k normally).
