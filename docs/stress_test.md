# Stress test: the biggest full day through Bronze and Silver

**Why:** everything so far ran on a 2% sample. Before the full-data run (Phase 10), we pushed the
biggest real day through the pipeline once, to check that it works at full size and fits
Databricks Free Edition.

**Day:** 2019-11-16, the peak of the mid-November sale. It has 6,502,957 rows (a 291 MB gzip),
about 4× a normal day.

**How:** the `ecom_stress_test` job (`databricks/jobs/ecom_stress_test.json`) runs Bronze and
then Silver with `suffix=_stress`, so it writes to separate tables. Those tables were dropped
afterwards.

## Results (run on 2026-12-11, serverless)

| Step | Time | Rows |
|---|---|---|
| Upload (Mac → landing Volume) | 39 s | 291 MB file |
| Bronze (Auto Loader) | 49 s | 6,502,957 loaded |
| Silver (clean, MERGE, sessions) | 53 s | 6,446,119 events, 989,879 sessions |
| **Total job run** | **1 min 44 s** | |

**Reconciliation:** 6,502,957 in = 6,446,119 valid + 14,004 duplicates + 42,834 quarantined ✅

- All quarantined rows had `price_not_positive` (0.66%). 42,834 rows held 42,805 distinct
  events; the other 29 were exact duplicates of quarantined rows.
- Duplicates were 0.22% of the day.

## What it tells us
- **It scales:** the biggest day takes under 2 minutes, end to end.
- **The full run should fit the free quota.** 110M rows is about 17 days the size of Nov 16, so
  we expect roughly 30 minutes of job time if it scales linearly. That's well within Free
  Edition's daily limits, and it can also be split across days.
- Free Edition doesn't record compute use in `system.billing.usage` (only storage shows up), so
  run time is the measure we use.
