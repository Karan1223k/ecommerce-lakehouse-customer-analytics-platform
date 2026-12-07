"""Bronze parsing and metadata, tested with the plain CSV reader (Auto Loader is Databricks-only)."""

import gzip
from datetime import date, datetime

import pytest

from ecom_lakehouse.bronze.ingest import CSV_OPTIONS, SOURCE_SCHEMA, add_metadata

HEADER = "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session\n"
GOOD = "2019-10-01 00:00:00 UTC,view,44600062,2103807459595387724,,shiseido,35.79,541312140,72d76fde-8bb3-4e00-8c23-a032dfed738c\n"
BAD = "2019-10-01 00:00:01 UTC,cart,not_a_number,2053013552326770905,appliances.kitchen,aqua,abc,554748717,9333dfbd-b87a-4708-9857-6336556b0fcc\n"


@pytest.fixture()
def bronze_df(spark, tmp_path):
    folder = tmp_path / "dt=2019-10-01"
    folder.mkdir()
    with gzip.open(folder / "events_2019-10-01.csv.gz", "wt") as f:
        f.write(HEADER + GOOD + BAD)
    df = spark.read.options(**CSV_OPTIONS).schema(SOURCE_SCHEMA).csv(str(tmp_path))
    return add_metadata(df)


def test_good_row_is_parsed_with_correct_types(bronze_df):
    row = bronze_df.filter("event_type = 'view'").first()
    assert row.event_time == datetime(2019, 10, 1, 0, 0, 0)  # "UTC" suffix understood
    assert row.product_id == 44600062
    assert row.category_id == 2103807459595387724  # needs a 64-bit integer
    assert row.price == pytest.approx(35.79)
    assert row.category_code is None  # empty field -> NULL, filled in Silver


def test_values_that_do_not_fit_the_schema_become_null(bronze_df):
    row = bronze_df.filter("event_type = 'cart'").first()
    assert row.product_id is None
    assert row.price is None
    assert row.user_id == 554748717  # the rest of the row is kept


def test_metadata_columns_are_added(bronze_df):
    row = bronze_df.first()
    assert row._source_file.endswith("dt=2019-10-01/events_2019-10-01.csv.gz")
    assert row._batch_date == date(2019, 10, 1)
    assert row._file_modified_at is not None
    assert row._ingested_at is not None


def test_folder_column_is_not_kept(bronze_df):
    assert "dt" not in bronze_df.columns


def test_column_order_matches_bronze_table(bronze_df):
    assert bronze_df.columns == [f.name for f in SOURCE_SCHEMA.fields] + [
        "_source_file",
        "_file_modified_at",
        "_batch_date",
        "_ingested_at",
    ]
