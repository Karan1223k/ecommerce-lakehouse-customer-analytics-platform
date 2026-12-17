# E-commerce Lakehouse and Customer Analytics Platform

[![CI](https://github.com/Karan1223k/ecommerce-lakehouse-customer-analytics-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/Karan1223k/ecommerce-lakehouse-customer-analytics-platform/actions/workflows/ci.yml)

I wanted one project that covers the whole path a data team owns: raw files arriving every day, a pipeline that cleans them without losing anything, checks that catch bad data before anyone sees it, and analysis someone could actually act on.

The data is two months of clicks from a large online electronics and appliances store (REES46, October and November 2019). 110 million views, carts and purchases, with no order ID, no customer table and no notes on known problems. A lot of the work was figuring out what the data really says.

**The short version**

- 109,950,743 events went through the pipeline one day at a time, 61 days in a row, and every single row is accounted for.
- The finance copy in Snowflake matches Databricks to the cent: $505,126,293.44 over 1,402,758 orders, 366 checks, 0 mismatches.
- 30% of buyers ordered on more than one day, and they bring in 66% of revenue. Most new buyers never make it there, so [my memo to marketing](reports/stakeholder_memo.md) is about that.
- It all runs on free tiers and trial credits. I paid $0.

## How it works

```mermaid
flowchart LR
    csv[Daily CSV file] --> land[Landing volume<br/>+ receipt]
    subgraph dbx [Databricks]
        land --> bronze[(Bronze<br/>raw copy)]
        bronze --> silver[(Silver<br/>clean events, sessions)]
        bronze -.-> q[(Quarantine)]
        silver --> gate{Quality gate}
        gate -->|pass| gold[(Gold, dbt<br/>star schema + marts)]
    end
    gate -->|fail| stop[Stop + Slack alert]
    gold --> sf[(Snowflake<br/>finance copy)]
    sf --> rec{Same to<br/>the cent?}
    gold --> kpi[Daily numbers<br/>in Slack]
    gold --> pq[Parquet on my laptop]
    pq --> nb[Notebooks]
    pq --> xl[Excel what-if]
    pq --> tb[Tableau dashboard]
```

Airflow runs everything from the file landing to the Slack message, once per day. This is Nov 30, the last day of the full run:

![Airflow run for Nov 30](docs/images/snowflake/08_airflow_nov30_graph.png)

| Part | Tool |
|---|---|
| Ingestion and cleaning | Databricks Free Edition, Auto Loader, PySpark, Delta Lake |
| Modelling | dbt, on Databricks, Snowflake and DuckDB |
| Scheduling | Airflow 3 in Docker |
| Finance copy | Snowflake |
| Alerts | Slack |
| Analysis | DuckDB, pandas, scikit-learn |
| Dashboard and reporting | Tableau Public, Excel |
| Checks on every push | GitHub Actions: ruff, pytest, and the dbt build on DuckDB |

Every design choice, and why I made it, is in [docs/DECISIONS.md](docs/DECISIONS.md).

## What the data says

![Daily revenue](analysis/figures/05_daily_revenue.png)

**The mid-November sale was the real event, not Black Friday.** Revenue over Nov 14 to 17 was about three times a normal stretch (+217%). Black Friday was +33%. But the 120,000 people who first bought during the sale mostly didn't stay: 11% ordered again within a week, against 18% for October's new buyers.

![Customer segments](analysis/figures/04_segments_share.png)

**A small group carries the store.** I clustered the 697,470 buyers by how they shop and got four groups I could explain. 14% of them bring in 53% of revenue.

A few more:

- 6.1% of visits that look at a product end in an order, and 59% of visits that add something to the cart leave without buying.
- Electronics converts best (7.6%). Apparel gets plenty of looking and little buying (1.9%).
- 82% of new buyers aren't back after a week, and only 19% of those return in the three weeks after.

**What I'd do about it:** send new buyers a reminder after 7 days, without a coupon. With the margin I assumed (20%, the data has no costs), a 5% coupon loses money, because most of it goes to people who were coming back anyway. Nobody has tried this, so the memo suggests testing it first. The [Excel workbook](bi/excel/customer_segments.xlsx) has a what-if sheet to play with the assumptions.

The full analysis is in five notebooks: [funnel](analysis/notebooks/01_funnel.ipynb), [cohorts](analysis/notebooks/02_cohorts.ipynb), [RFM](analysis/notebooks/03_rfm.ipynb), [segments](analysis/notebooks/04_segmentation.ipynb) and [sale events](analysis/notebooks/05_sale_events.ipynb).

**Dashboard:** I'm building a four-page one in Tableau Public (overview, funnel, cohorts, segments). The data behind it is ready in [`bi/tableau/`](bi/tableau/), and the link will go here once it's published.

## The data had problems

I profiled all 110M rows before building anything, and it changed a lot of the design.

- **Nov 15 has zero purchases** while views look normal. That's the store's tracking going down, not a sales crash, so the pipeline flags that day. Hour by hour the gap is bigger, about 47 busy hours between Nov 14 and 17, so the sale was even better than it looks.
- **Cart tracking changes in steps** on fixed dates with nothing else moving, and a third of orders have no cart event at all. So I never compare cart rates across weeks.
- **939 session IDs are shared by different users**, which is why a session here is user plus session ID.
- 130,635 exact duplicates, and 256,773 rows with a price of 0 or no session. Those go to quarantine with the reason, not the bin.
- Nov 4 had 32% more traffic. It turned out to be a public holiday in Russia, where the store is based.

Two months is also short. Anyone who was already a customer before October looks new here, and nothing after Black Friday can be measured.

## How each part works

**Bronze and Silver.** Auto Loader picks up each new file once and keeps values that don't fit the schema instead of dropping them. Silver gives every event an ID (a hash of all its columns), so loading the same file twice changes nothing. Each day has to add up: rows in = valid + duplicates + quarantined.

**Quality gate.** Every new day is checked against its delivery receipt, for unique IDs, quarantine rate and normal volume, in total and for views, carts and purchases separately. A failure posts to Slack and stops the day. I replayed the volume rule over all 61 days before picking a threshold: the worst normal day was 27% off, so the limit is 30%. The full run had 0 failures and 32 warnings. To prove it can stop things, I fed it a broken day with 80% of purchases removed, and it did.

**Gold.** dbt builds a star schema plus tables for daily KPIs, the funnel, cohorts and RFM. Product prices change all the time (205,415 products, 617,532 versions), so `dim_product` keeps the full history and every event links to the version that was valid that day. 50 dbt tests run with each build.

**Airflow.** Days run one at a time and in order, because visits run past midnight and prices build on the day before. Tasks retry with growing waits, and a run that hangs raises an alert.

**Snowflake.** Finance gets a small copy, only orders and order lines, with its own dbt models. After each load six numbers are compared with Databricks with zero tolerance, and any difference fails the run.

![Reconciliation in Snowflake](docs/images/snowflake/01_reconciliation_summary.png)

**Slack.** The day's numbers, and a warning when a day looks odd. On the left two normal days, on the right Black Friday, which gets a yellow warning but isn't stopped because it's a known event.

<img src="docs/images/slack/01_daily_kpis.png" width="400" alt="Daily numbers in Slack"> <img src="docs/images/slack/02_black_friday_warning.png" width="400" alt="Black Friday warning in Slack">

<details>
<summary>More screenshots from Snowflake</summary>

The spending cap. The warehouse shuts off at 20 credits a month, and the whole project used 2.

![Spending cap](docs/images/snowflake/04_spending_cap.png)

Daily revenue, split into new and returning customers. It's 60 rows and not 61 because Nov 15 has no orders.

![Daily revenue in Snowflake](docs/images/snowflake/02_daily_revenue.png)

Top categories per month. Electronics is about three quarters of revenue.

![Top categories](docs/images/snowflake/03_top_categories.png)

</details>

## The full run

I built everything on a 2% sample of users first (with all their events, so journeys stay complete), then ran the full data through Airflow from an empty start.

| | |
|---|---|
| Events | 109,950,743 |
| Days | 61, all green |
| Time per day | 4.6 minutes on average, 6.4 at worst |
| Total run time | about 4.6 hours |
| Databricks jobs at list price | $2.24 (free on Free Edition, and not counting the SQL warehouse) |
| Snowflake | 2 trial credits |

Time, rows and cost for each day are in [`reports/`](reports/).

## Bugs worth remembering

- **The retry that hid a failure.** Databricks retries failed tasks on its own, and my gate skipped days it had already checked, so the retry quietly passed a day that had just failed. Now a day only counts once it passes.
- **The run that did nothing.** Airflow's Databricks operator can reattach to an old job run. My first full day "succeeded" by picking up an old sample run.
- **History without history.** The first product snapshot read from a view with the date frozen into it, so every replayed day saw all 61 days at once. I caught it by looking at the dates after two days.
- **The wrong day.** My laptop's time zone moved late evening orders into the next day. Everything is pinned to UTC now.
- **Loyal customers who weren't.** Sale buyers looked as loyal as everyone else until I noticed that 73% of Nov 17's new buyers had a "second order" the same day, from the tracker catching up. Only orders on a later day count as coming back.

## Running it

The quickest way to see something work needs no accounts at all, only [uv](https://docs.astral.sh/uv/) and Java 17:

```bash
make setup     # Python 3.12, dependencies, .env
make test      # unit tests, on a local Spark session
make dbt-ci    # builds and tests the Gold models on DuckDB with a small real slice of the data
```

For the whole pipeline you'll also need Docker, a free [Databricks Free Edition](https://www.databricks.com/learn/free-edition) account and a Kaggle API token. Fill in `.env`, then:

```bash
make data                                # download, split into daily files, build the 2% sample
make db-setup                            # catalog, schemas, volumes
make deploy                              # push code, notebooks and jobs to Databricks
make airflow-up                          # Airflow on http://localhost:8080
make airflow-backfill START=2019-10-01 END=2019-11-30
```

Then `make export-bi` pulls the results down for the notebooks, and `make tableau-data` and `make segment-workbook` build the files in `bi/`. Slack and Snowflake are optional. `make help` lists everything else.

<details>
<summary>Things that tripped me up</summary>

- New Databricks accounts sometimes refuse to run anything until you click **Verify identity** at the top of the workspace. It's free and doesn't ask for a card.
- Free Edition has daily compute limits. If you go over, it pauses until the next day. Nothing gets charged.
- In Airflow 3 a paused DAG won't run backfills, so unpause `ecom_daily` first. Its dates end in 2019, so nothing new gets scheduled.
- All the Airflow containers need the same `AIRFLOW_JWT_SECRET` (any random string in `.env`), or tasks fail with "Invalid auth token".
- On a Mac, run `caffeinate -i` during a long backfill. If the laptop sleeps, tasks get marked failed and Docker's clock drifts, which also shows up as "Invalid auth token". Restarting Docker fixes the clock.
- For Slack, make an app with the `incoming-webhook` scope, put the URL in `SLACK_WEBHOOK_URL` and run `make slack-secret`. Without it, alerts are just printed.

</details>

## Where things are

| Folder | What's in it |
|---|---|
| `src/ecom_lakehouse/` | the pipeline logic, as a normal Python package |
| `databricks/` | thin notebooks that call the package, and the job definitions |
| `dbt/lakehouse/`, `dbt/finance/` | the Gold models, and finance's models on Snowflake |
| `airflow/` | the Docker setup and the `ecom_daily` DAG |
| `analysis/` | notebooks and charts |
| `bi/` | the Excel workbook and the dashboard data |
| `reports/` | the memo, and the logs from the full run |
| `scripts/`, `tests/` | command line tools and unit tests |

## Data

[eCommerce behavior data from multi category store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) by REES46 / Open CDP. The full data isn't in this repo, `make data` downloads it. Only totals and a small slice for the tests (`tests/fixtures/`) are committed.
