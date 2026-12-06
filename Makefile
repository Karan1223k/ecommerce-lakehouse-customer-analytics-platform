.PHONY: help setup check-env spark-check db-check lint test clean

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

lint:            ## Run ruff
	uv run ruff check .

test:            ## Run unit tests
	uv run pytest

clean:           ## Remove caches and local Spark files
	rm -rf .pytest_cache .ruff_cache spark-warehouse metastore_db derby.log
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
