# Data quality

Bad data is stopped in two places:

1. **Before it's written:** Delta CHECK constraints on the Silver tables (`quality/constraints.py`)
   - `silver.events`: `price > 0`, a valid `event_type`, a non-blank session
   - `silver.sessions`: duration ≥ 0, end ≥ start, views + carts + purchases = events,
     revenue ≥ 0, converted ⇔ at least one purchase
2. **After it's written:** the quality gate (`databricks/notebooks/05_quality_gate.py`) runs after
   Silver in the `ecom_pipeline` job. Any **fail** sends a Slack alert and stops the job.

## Checks (per delivery day)

| Check | Rule | Severity |
|---|---|---|
| `receipt_rows_match` | Bronze rows = rows in the delivery receipt | fail |
| `silver_reconciles` | rows in = valid + duplicates + quarantined | fail |
| `quarantine_rate` | > 1% warns, > 5% fails | warn / fail |
| `event_id_unique` | no repeated `event_id` | fail |
| `events_on_delivery_day` | every event's date = its delivery day | fail |
| `volume_total` / `view` / `purchase` | within ±30% (full) or ±40% (sample) of the previous 7 normal days | fail; warns on known events |
| `volume_cart` | same rule | warn only (tracking changes, D48) |

The first 7 days are `skipped`, because they have no baseline yet. Every result is stored in
`ecom.quality.dq_results` (run_id, run_date, check_name, status, observed, expected, details).

## How the thresholds were chosen
The volume rule was simulated on all 61 real days before it was built
(`analysis`: daily counts from the profiling database):

| Data | Worst normal day | Threshold | False failures |
|---|---|---|---|
| Full (110M rows) | 27% | 30% | 0 |
| 2% sample | 35% | 40% | 0 |

Days that are known to be unusual only warn and are left out of the baseline: the
mid-November sale (Nov 14–17), the Nov 15 purchase outage, Black Friday (Nov 29) and
National Unity Day (Nov 4, a Russian public holiday with +32% traffic).

## Results

**All 61 sample days** (run `416264788466779`): 492 pass, **0 fail**, 29 warn, 28 skipped.
The warnings are exactly the explained ones: the sale days, Black Friday, Nov 4, cart tracking
changes, and **Nov 15 purchases at -100%** (the outage was caught).

**Deliberately broken day** (`ecom_dq_demo`, Oct 22 with 80% of purchases removed and 8% of views
at price 0): the gate **failed**, the job stopped and a Slack alert was sent, with 3 failures:

| Check | Observed | Expected |
|---|---|---|
| `receipt_rows_match` | 28,599 rows | 29,060 (receipt): 461 rows missing |
| `quarantine_rate` | 7.6% (2,186 rows) | ≤ 5% |
| `volume_purchase` | 107 purchases | 535 ± 30% (Oct 15–21 average): -80% |

## A bug the testing found
Serverless jobs retry a failed task automatically. The first version of the gate treated any
day that already had results as "checked", so **the retry passed the day the first attempt had
failed**. Now a day only counts as checked after a run with no failures for it (D50). A unit test
covers this case, and in the demo the retry fails too.
