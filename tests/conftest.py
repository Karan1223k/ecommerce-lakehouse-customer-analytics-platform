import os
import time

import pytest

# Run tests in UTC so Python shows timestamps the way they are stored.
os.environ["TZ"] = "UTC"
time.tzset()


@pytest.fixture(scope="session")
def spark():
    from ecom_lakehouse.common.spark import get_local_spark

    session = get_local_spark("tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
