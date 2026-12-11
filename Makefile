.PHONY: help setup check-env spark-check db-check db-setup deploy job bronze silver stress quality slack-secret upload data download split sample profile lint test clean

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
