# E-commerce Lakehouse and Customer Analytics Platform

I wanted one project that covers the whole path a data team owns: raw files arriving every day, a pipeline that cleans them without losing anything, checks that catch bad data before anyone sees it, and analysis someone could actually act on.

The data is the public REES46 dataset from a large online electronics and appliances store: about 110 million view, cart and purchase events from October and November 2019. There's no order ID, no customer table and no documentation of known problems, so a lot of the work is figuring out what the data really says.

Everything runs on free tiers. Total cost so far: $0.

It's still in progress. Bronze, Silver, the quality checks and the dbt Gold layer are done. Next up are Airflow, a small Snowflake add-on, the full 110M-row run, the analysis and the dashboards. Every design choice, and why I made it, is in [docs/DECISIONS.md](docs/DECISIONS.md).

## How it works

```
daily CSV files
   -> landing Volume (each file gets a receipt with its row count and checksum)
   -> Bronze: Auto Loader, raw copy, nothing dropped
   -> Silver: cleaned, deduplicated, bad rows quarantined, sessions built
   -> quality gate: 9 checks per day, Slack alert and stop on failure
   -> Gold (dbt): star schema + KPI, funnel, cohort and RFM tables
   -> analysis notebooks, Tableau Public, Excel
```

I develop on a 2% sample of users (with all their events, so journeys stay complete) and only run the full 110M rows once the pipeline is solid. That keeps everything inside the free compute limits. The numbers below are from the sample unless I say otherwise.

## Things I found in the data

I profiled all 110M rows in DuckDB before building anything, and it changed a lot of the design:

- **Nov 15 has zero purchases logged** while views look normal. That's a tracking outage on the store's side, not a sales crash, so the pipeline flags that day instead of reporting it as one.
- The real spike is a mid-November sale (Nov 14 to 17, up to 6.5M events a day against about 1.5M normally). Black Friday is a small bump next to it.
- Cart tracking changes several times. Cart counts jump or drop by 50 to 360% on certain days with nothing else moving, so I don't compare cart numbers across those periods.
- 130K exact duplicate rows, 256K events with a price of 0, and 939 session IDs shared between different users. That last one is why a session here is user plus session ID.
- Nov 4 had 32% more traffic. It turned out to be National Unity Day, a public holiday in Russia, where the store is based.

## Bronze and Silver

Bronze is Auto Loader reading each new daily file into a Delta table. It remembers which files it has seen, so a rerun loads nothing, and values that don't fit the schema are kept in a rescued column instead of being dropped.

Silver cleans that up. Every event gets an ID that's a hash of all its columns, loads are insert-only MERGEs on that ID, and anything with a price of 0 or a missing session goes to a quarantine table along with the reason. Each day is reconciled: rows in = valid + duplicates + quarantined. A sessions table keeps one row per visit and gets recomputed when a visit runs past midnight into the next day's file.

Before trusting it with everything, I ran the biggest real day through it once. Nov 16, the sale peak: 6.5M rows, a 291 MB file.

| Step | Time |
|---|---|
| Bronze | 49 s |
| Silver | 53 s |
| Whole job | 1 min 44 s |

Every row was accounted for (6,446,119 valid, 14,004 duplicates, 42,834 quarantined). The full dataset is roughly 17 days that size, so the full run should take around half an hour.

## Data quality

After each Silver run a quality gate checks every new day. If anything fails it posts to Slack and the job stops there.

It checks that the rows match the delivery receipt, that Silver adds up, that the quarantine rate stays low, that event IDs are unique and dated on the right day, and that volume is normal compared with the week before, both in total and for views, carts and purchases separately. The Silver tables also have Delta CHECK constraints, so some bad rows can't be written in the first place.

I didn't want to guess the volume threshold, so I replayed the rule over all 61 days first. On the full data the worst normal day was 27% off, so ±30% works. The 2% sample has far fewer buyers and swings more (35% at worst), so it gets ±40%. That gives no false alarms on either, and Nov 15 still gets caught. Days that are known to be odd (the sale, Black Friday, Nov 4 and the outage) only warn. Carts only ever warn because of the tracking changes.

On all 61 sample days the gate passed 492 checks with 0 failures and 29 warnings, every one of them explainable. To make sure it actually stops things, I built a broken copy of Oct 22 with 80% of purchases removed and 8% of prices set to 0. It failed on 3 checks (461 rows missing against the receipt, 7.6% quarantined, purchases down 80%), stopped the job and sent the Slack alert.

One bug I only found by testing it: Databricks retries a failed task automatically, and my first version counted a day as checked as soon as it had results, so the retry quietly passed a day that had just failed. Now a day only counts once a run passes it with no failures.

## Gold layer (dbt)

The dbt project in `dbt/lakehouse` builds the star schema and the tables the analysis and dashboards will use:

- `dim_date` (with the known events and a flag for days whose KPIs can't be trusted), `dim_category`, `dim_user`, and `dim_product`, which keeps the full history of price, brand and category changes
- `fct_events` (every event, linked to the product version that was valid at the time) and `fct_orders`. There's no order ID in the data, so an order is a visit with at least one purchase
- `mart_daily_kpis`, `mart_funnel` (view to cart to purchase by day and category), `mart_cohort_retention` (weekly buyer cohorts) and `mart_rfm` (8 customer segments)

```mermaid
flowchart LR
    se[(silver.events)] --> stg_events
    ss[(silver.sessions)] --> stg_sessions
    stg_events --> int_product_daily_state --> snap_product --> dim_product
    known_events[/known_events/] --> dim_date
    stg_events --> dim_date
    stg_events --> dim_category
    stg_events --> fct_events
    dim_product --> fct_events
    stg_events --> fct_orders
    fct_orders --> dim_user
    dim_date --> mart_daily_kpis
    fct_events --> mart_daily_kpis
    fct_orders --> mart_daily_kpis
    fct_events --> mart_funnel
    fct_orders --> mart_cohort_retention
    dim_user --> mart_cohort_retention
    fct_orders --> mart_rfm
```

Product history uses a dbt snapshot. Since the data is historical, I replayed it one day at a time, Oct 1 to Nov 30, so each price change starts on the day it was first seen and not on the day I ran it. On the sample that's 106,247 products with 200,133 versions between them; one product went through 57 prices in two months. Every event finds its product version. Revenue always comes from the price on the event itself, because a daily snapshot can't see prices that change within a day.

There are 65 dbt tests: keys, relationships (every event has to find its date, user, category and product version), a custom row-count anomaly test, and a few of my own, like order revenue having to equal the sum of purchase prices exactly. The full build on Databricks takes about a minute.

The same SQL also runs offline on DuckDB against a small real slice of the data in `tests/fixtures` (113K events), so the models can be tested with no cloud account at all. That slice is what CI will use.

## Running it

You'll need Python 3.12, [uv](https://docs.astral.sh/uv/), Java 17, a free [Databricks Free Edition](https://www.databricks.com/learn/free-edition) account and a Kaggle API token. Copy `.env.example` to `.env` and fill it in (`make setup` does the copy for you).

```bash
make setup          # Python, dependencies, .env
make data           # download from Kaggle, split into daily files, build the 2% sample
make db-check       # check the Databricks token works
make db-setup       # catalog, schemas and volumes
make deploy         # push code, notebooks and jobs to Databricks
make upload DATE=2019-10-01
make job NAME=ecom_pipeline      # Bronze -> Silver -> quality gate
make dbt-build      # Gold layer on Databricks
make dbt-ci         # Gold layer offline on DuckDB
make test           # Python unit tests
```

`make help` lists the rest.

A few things that tripped me up:

- New Databricks Free Edition accounts sometimes refuse to run anything ("runs disabled", "organization not active") until you click **Verify identity** at the top of the workspace. It's free and doesn't ask for a card.
- On Free Edition the catalog has to be created with SQL; the API call fails. `make db-setup` already does it that way.
- Free Edition has daily compute limits. If you go over, compute just pauses until the next day. Nothing gets charged.
- For Slack alerts, make an app at api.slack.com/apps (from scratch), give it the `incoming-webhook` scope, install it to a channel, put the URL in `SLACK_WEBHOOK_URL` and run `make slack-secret`. Without it, alerts are just printed.

## Where things are

- `src/ecom_lakehouse/` has the pipeline logic as a normal Python package, so it can be tested on a laptop. The notebooks in `databricks/notebooks/` just call it.
- `databricks/jobs/` has the job definitions as JSON, deployed with `make deploy`.
- `dbt/lakehouse/` is the Gold layer.
- `scripts/` has the command-line tools (download, split, upload a day, run a job, snapshot backfill).
- `tests/` has the unit tests and the small data slice for offline dbt runs.
- `docs/DECISIONS.md` has every decision with its reason.

## Data

[eCommerce behavior data from multi category store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) by REES46 / Open CDP. The full data isn't in this repo; `make data` downloads it. The only data committed is the small slice in `tests/fixtures/`.
