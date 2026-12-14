-- One-time Snowflake setup for the finance copy. Run it once in a Snowsight worksheet.
-- Replace <PUBLIC_KEY> with the contents of .secrets/snowflake_rsa_key.pub.txt
-- (make snowflake-setup-sql prints a ready-to-paste copy with the key filled in).

USE ROLE ACCOUNTADMIN;

-- Hard stop on spend: the trial has free credits but I don't want a runaway query eating them.
CREATE RESOURCE MONITOR IF NOT EXISTS finance_monitor
  WITH CREDIT_QUOTA = 20
  FREQUENCY = MONTHLY
  START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 80 PERCENT DO NOTIFY
           ON 100 PERCENT DO SUSPEND_IMMEDIATE;

-- Smallest warehouse, sleeps after 60 seconds of nothing.
CREATE WAREHOUSE IF NOT EXISTS finance_wh
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  RESOURCE_MONITOR = finance_monitor;

-- My trial account made this an adaptive warehouse, and the size, auto suspend and monitor
-- above got dropped (SHOW WAREHOUSES had resource_monitor = null). So attach the monitor again.
-- (Snowflake won't let the same monitor sit on the account too, I tried.)
ALTER WAREHOUSE finance_wh SET RESOURCE_MONITOR = finance_monitor;

CREATE DATABASE IF NOT EXISTS finance;
CREATE SCHEMA IF NOT EXISTS finance.raw;     -- gold tables copied from Databricks
CREATE SCHEMA IF NOT EXISTS finance.marts;   -- dbt models for finance
CREATE SCHEMA IF NOT EXISTS finance.audit;   -- reconciliation results

CREATE FILE FORMAT IF NOT EXISTS finance.raw.parquet_ff TYPE = PARQUET;
CREATE STAGE IF NOT EXISTS finance.raw.gold_stage FILE_FORMAT = finance.raw.parquet_ff;

-- Role for the pipeline: can use the warehouse and owns everything in FINANCE.
CREATE ROLE IF NOT EXISTS finance_loader;
GRANT USAGE ON WAREHOUSE finance_wh TO ROLE finance_loader;
GRANT USAGE ON DATABASE finance TO ROLE finance_loader;
GRANT ALL ON SCHEMA finance.raw TO ROLE finance_loader;
GRANT ALL ON SCHEMA finance.marts TO ROLE finance_loader;
GRANT ALL ON SCHEMA finance.audit TO ROLE finance_loader;
GRANT USAGE ON FILE FORMAT finance.raw.parquet_ff TO ROLE finance_loader;
GRANT READ, WRITE ON STAGE finance.raw.gold_stage TO ROLE finance_loader;
GRANT ROLE finance_loader TO ROLE SYSADMIN;

-- Login for Airflow and dbt. Service users sign in with a key pair, no password, no MFA prompt.
CREATE USER IF NOT EXISTS ecom_pipeline
  TYPE = SERVICE
  RSA_PUBLIC_KEY = '<PUBLIC_KEY>'
  DEFAULT_ROLE = finance_loader
  DEFAULT_WAREHOUSE = finance_wh
  COMMENT = 'Airflow + dbt for the ecom lakehouse finance copy';
GRANT ROLE finance_loader TO USER ecom_pipeline;

-- What to put in .env as SNOWFLAKE_ACCOUNT:
SELECT CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME() AS snowflake_account;
