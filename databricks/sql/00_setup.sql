-- Phase 3: Unity Catalog layout for the lakehouse.
-- Safe to rerun: every statement uses IF NOT EXISTS.
-- Run with: make db-setup

CREATE CATALOG IF NOT EXISTS ecom
  COMMENT 'E-commerce lakehouse (REES46, Oct-Nov 2019)';

CREATE SCHEMA IF NOT EXISTS ecom.landing COMMENT 'Daily files exactly as delivered';
CREATE SCHEMA IF NOT EXISTS ecom.bronze  COMMENT 'Raw events in Delta, nothing removed';
CREATE SCHEMA IF NOT EXISTS ecom.silver  COMMENT 'Cleaned, deduplicated events and sessions';
CREATE SCHEMA IF NOT EXISTS ecom.gold    COMMENT 'Star schema and marts built by dbt';
CREATE SCHEMA IF NOT EXISTS ecom.quality COMMENT 'Data quality results';
CREATE SCHEMA IF NOT EXISTS ecom.ops     COMMENT 'Pipeline state: checkpoints, run logs';

-- Landing files: /Volumes/ecom/landing/raw_events/<mode>/dt=YYYY-MM-DD/events_YYYY-MM-DD.csv.gz
CREATE VOLUME IF NOT EXISTS ecom.landing.raw_events
  COMMENT 'Daily event files, one folder per day, separate folders for sample and full data';

-- One small JSON receipt per delivered day; written only after the data file is verified
CREATE VOLUME IF NOT EXISTS ecom.landing.control
  COMMENT 'Delivery receipts (row count, size, sha256) per day';

-- Auto Loader checkpoints and schema tracking (Phase 4)
CREATE VOLUME IF NOT EXISTS ecom.ops.checkpoints
  COMMENT 'Streaming checkpoints';
