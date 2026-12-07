from datetime import date

from ecom_lakehouse.landing.upload import Receipt, data_path, needs_upload, receipt_path

DAY = date(2019, 10, 1)


def make_receipt(sha: str) -> Receipt:
    return Receipt("2019-10-01", "sample", "f", 1, 1, sha, "2026-01-01T00:00:00+00:00")


def test_data_path_has_one_folder_per_day_and_mode():
    assert data_path(DAY, "sample", catalog="ecom") == (
        "/Volumes/ecom/landing/raw_events/sample/dt=2019-10-01/events_2019-10-01.csv.gz"
    )


def test_receipt_path_is_outside_the_data_folder():
    path = receipt_path(DAY, "full", catalog="ecom")
    assert path == "/Volumes/ecom/landing/control/full/2019-10-01.json"
    assert "raw_events" not in path  # Auto Loader must never pick up receipts


def test_first_delivery_uploads():
    assert needs_upload(None, "abc", force=False)


def test_same_content_is_skipped():
    assert not needs_upload(make_receipt("abc"), "abc", force=False)


def test_changed_content_is_replaced():
    assert needs_upload(make_receipt("abc"), "xyz", force=False)


def test_force_always_uploads():
    assert needs_upload(make_receipt("abc"), "abc", force=True)
