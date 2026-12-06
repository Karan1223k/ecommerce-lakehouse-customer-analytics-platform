# Setup guide

How to get this project running on a fresh Mac. Never enter a credit card on any of these sites.

## 1. Local tools
| Tool | Install |
|---|---|
| Homebrew | https://brew.sh |
| uv | `brew install uv` |
| Java 17 | `brew install openjdk@17` |
| Docker Desktop (needed from Phase 8) | `brew install --cask docker-desktop` (asks for your Mac password), then open Docker once |

Then, from the project folder:
```bash
make setup        # installs Python 3.12 and all packages, and creates .env
make check-env    # checks the tools
make spark-check  # starts local Spark with Delta
```

## 2. Kaggle (dataset download)
1. Sign up at https://www.kaggle.com.
2. Go to **Settings → API → Create New Token** and copy the token (it starts with `KGAT_`).
3. Put it in `.env` as `KAGGLE_API_TOKEN`.

## 3. Databricks Free Edition
1. Sign up at https://www.databricks.com/learn/free-edition.
2. Copy the workspace URL (for example `https://dbc-xxxx.cloud.databricks.com`) into `.env` as `DATABRICKS_HOST`.
3. In the workspace, click your profile picture → **Settings → Developer → Access tokens → Generate new token**.
   Give it a 90-day lifetime and put it in `.env` as `DATABRICKS_TOKEN`.
4. Use only the base address for the host (everything before `/browse`).
5. Check the connection: `make db-check`.

## 4. Later phases
- **Slack** (Phase 6): a free workspace plus an incoming webhook goes in `SLACK_WEBHOOK_URL`.
- **Snowflake** (Phase 9 only): a 30-day trial, then set `SNOWFLAKE_ENABLED=true`.
