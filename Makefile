.PHONY: tableau-data segment-workbook reset export-bi run-log help setup check-env spark-check db-check db-setup deploy job bronze silver stress quality slack-secret dbt-build dbt-ci dbt-docs dbt-backfill ci-fixtures airflow-up airflow-down airflow-backfill snowflake-check dbt-finance snowflake-backfill upload data download split sample profile lint test clean

help:            ## Show available commands
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

setup:           ## Install Python 3.12 and all dependencies into .venv
	uv python install 3.12
	uv sync
	@test -f .env || (cp .env.example .env && echo "Created .env from .env.example. Fill in your keys.")

check-env:       ## Verify local tools are installed
	uv run python scripts/check_env.py

spark-check:     ## Start a local Spark + Delta session and run a tiny job
	uv run python scripts/check_spark.py

db-check:        ## Verify the Databricks token works
	uv run python scripts/check_databricks.py

db-setup:        ## Create the Databricks catalog, schemas and volumes
	uv run python scripts/run_sql.py databricks/sql/00_setup.sql

deploy:          ## Deploy code, notebooks and jobs to Databricks
	uv run python scripts/deploy_databricks.py

job:             ## Run a Databricks job: make job NAME=ecom_bronze [ARGS="--param mode=full"]
	uv run python scripts/run_job.py $(NAME) $(ARGS)

bronze:          ## Load new delivered files into Bronze on Databricks
	uv run python scripts/run_job.py ecom_bronze

silver:          ## Process new Bronze days into Silver on Databricks
	uv run python scripts/run_job.py ecom_silver

stress:          ## Stress test: Nov 16 full day through Bronze and Silver (separate tables)
	uv run python scripts/run_job.py ecom_stress_test

quality:         ## Run the data quality gate on newly processed days
	uv run python scripts/run_job.py ecom_quality_gate

slack-secret:    ## Copy SLACK_WEBHOOK_URL from .env to Databricks secrets and send a test
	uv run python scripts/set_slack_secret.py

DBT = cd dbt/lakehouse && uv run --group dbt --env-file ../../.env dbt

dbt-build:       ## Build and test the Gold layer on Databricks (dbt)
	$(DBT) build --profiles-dir .

dbt-ci:          ## Build and test the Gold layer offline on DuckDB fixtures (no cloud)
	uv run python scripts/build_ci_db.py
	cd dbt/lakehouse && uv run --group dbt dbt build --target ci --profiles-dir . --target-path target_ci

dbt-docs:        ## Generate and open the dbt docs site (lineage graph)
	$(DBT) docs generate --profiles-dir .
	$(DBT) docs serve --profiles-dir . --port 8081

dbt-backfill:    ## Replay the product snapshot day by day: make dbt-backfill START=2019-10-01 END=2019-11-30
	uv run --env-file .env python scripts/dbt_snapshot_backfill.py --start $(START) --end $(END)

ci-fixtures:     ## Export a small real Silver slice to tests/fixtures (for dbt-ci)
	uv run python scripts/export_ci_fixtures.py

AIRFLOW = docker compose --env-file .env -f airflow/docker-compose.yaml

SF = uv run --group snowflake --group dbt --env-file .env

snowflake-check: ## Check the Snowflake key-pair login works
	$(SF) python -W ignore -c "from ecom_lakehouse.export.snowflake import snowflake_conn; print(snowflake_conn().cursor().execute('select current_user(), current_role(), current_warehouse()').fetchone())"

dbt-finance:     ## Build the finance models on Snowflake
	cd dbt/finance && SNOWFLAKE_PRIVATE_KEY_ABS=$(CURDIR)/.secrets/snowflake_rsa_key.p8 uv run --group dbt --env-file ../../.env dbt build --profiles-dir .

snowflake-backfill: ## Load days into Snowflake + reconcile: make snowflake-backfill START=2019-10-01 END=2019-11-30
	$(SF) python -W ignore scripts/snowflake_backfill.py --start $(START) --end $(END)

reset:           ## Wipe the cloud tables before a replay: make reset MODE=sample|full|all
	$(SF) python -W ignore scripts/reset_env.py --mode $(MODE) --snowflake --yes

export-bi:       ## Pull the gold tables down to Parquet in bi/exports/ (for Tableau and notebooks)
	uv run --env-file .env python -W ignore scripts/export_bi.py

tableau-data:    ## Build the small CSVs behind the Tableau dashboard (needs export-bi + notebook 04)
	uv run python scripts/tableau_extracts.py

segment-workbook: ## Build the Excel segment workbook with the what-if sheet
	uv run python -W ignore scripts/segment_workbook.py

run-log:         ## Durations, rows and cost of a replay: make run-log SINCE=2026-12-14T23:20:00Z
	uv run python scripts/run_log.py --since $(SINCE)

airflow-up:      ## Start Airflow in Docker (UI on http://localhost:8080)
	$(AIRFLOW) up -d --build

airflow-down:    ## Stop Airflow (keeps its database)
	$(AIRFLOW) down

airflow-backfill: ## Replay days through ecom_daily: make airflow-backfill START=2019-10-01 END=2019-11-30
	$(AIRFLOW) exec airflow-scheduler airflow backfill create --dag-id ecom_daily \
		--from-date $(START) --to-date $(END) --max-active-runs 1 --reprocess-behavior completed

upload:          ## Deliver one day to Databricks: make upload DATE=2019-10-01 [MODE=full]
	uv run python scripts/upload_day.py --date $(DATE) $(if $(MODE),--mode $(MODE),)

data: download split sample  ## Download, split and sample the dataset

download:        ## Download the raw monthly CSVs from Kaggle
	uv run python scripts/download_data.py

split:           ## Split the monthly CSVs into 61 daily files + manifest
	uv run python scripts/split_daily.py

sample:          ## Build the 2% user-based development sample
	uv run python scripts/make_sample.py --pct 2

profile:         ## Run the profiling notebook on the full data
	cd analysis/notebooks && uv run jupyter nbconvert --to notebook --execute --inplace \
		--ExecutePreprocessor.timeout=3600 00_profiling.ipynb

lint:            ## Run ruff
	uv run ruff check .

test:            ## Run unit tests
	uv run pytest

clean:           ## Remove caches and local Spark files
	rm -rf .pytest_cache .ruff_cache spark-warehouse metastore_db derby.log
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
