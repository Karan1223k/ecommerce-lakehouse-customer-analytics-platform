"""Start a local Spark + Delta session, write a tiny Delta table and read it back."""

import tempfile

from ecom_lakehouse.common.spark import get_local_spark


def main() -> None:
    spark = get_local_spark("spark-check")
    with tempfile.TemporaryDirectory() as tmp:
        df = spark.createDataFrame(
            [("view", 10.0), ("cart", 10.0), ("purchase", 10.0)], ["event_type", "price"]
        )
        df.write.format("delta").save(tmp)
        rows = spark.read.format("delta").load(tmp).count()
    print(f"Spark {spark.version} with Delta OK: wrote and read {rows} rows")
    spark.stop()


if __name__ == "__main__":
    main()
