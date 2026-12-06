# Free-tier limits

Checked on 2026-12-06. Recheck these before relying on them, because vendors change limits.

## Databricks Free Edition
Source: [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)

| Area | Limit | What it means for this project |
|---|---|---|
| Compute | Serverless only. Custom clusters aren't supported. | Notebooks and jobs run on serverless compute. Auto Loader runs with `trigger(availableNow=True)`. |
| SQL warehouse | 1 warehouse, size 2X-Small | Enough for dbt and the marts. |
| Daily quota | Going over the quota shuts compute off for the rest of the day (in extreme cases, the month). Data and settings are kept. | We develop on the 2% sample and run the full data only in Phase 10. |
| Jobs | At most 5 job tasks running at once | Our DAG runs one day at a time (`max_active_runs=1`). |
| Pipelines | 1 active pipeline per pipeline type | We don't use Lakeflow pipelines. We use notebooks with Auto Loader. |
| Support / SLA | None | Fine for a portfolio. |
| Use | Non-commercial only | Fine for a portfolio. |

**Serverless runtime:** Python 3.12 in environment versions 3–6 ([environment versions](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/)). The local setup matches this with Python 3.12 and PySpark 4.2.

**Still to confirm in the workspace (Phase 3):** creating a catalog and Volume, and writing to a Volume with a personal access token.

## Snowflake (Phase 9 only)
30-day trial with no credit card. When it ends the account is locked and you aren't billed. See decisions D5, D7 and D8.

## Other tools
| Tool | Limit |
|---|---|
| GitHub Actions | Free for public repos |
| Kaggle API | Free |
| Tableau Public | Free. Everything published is public. |
| Slack | Free workspace, incoming webhooks allowed |
| Docker Desktop | Free for personal use |
