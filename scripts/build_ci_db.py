"""Build the DuckDB database dbt's `ci` target reads: schema `silver` loaded from the fixtures.

    uv run python scripts/build_ci_db.py   (then: make dbt-ci)
"""

import duckdb

from ecom_lakehouse.common.config import PROJECT_ROOT

FIXTURES = PROJECT_ROOT / "tests" / "fixtures"
DB = PROJECT_ROOT / "dbt" / "lakehouse" / "ci.duckdb"


def main() -> None:
    DB.unlink(missing_ok=True)
    con = duckdb.connect(str(DB))
    con.execute("CREATE SCHEMA silver")
    for name in ("events", "sessions"):
        con.execute(
            f"CREATE TABLE silver.{name} AS SELECT * FROM read_parquet(?)",
            [str(FIXTURES / f"silver_{name}.parquet")],
        )
        n = con.execute(f"SELECT count(*) FROM silver.{name}").fetchall()[0][0]
        print(f"silver.{name}: {n:,} rows")
    con.close()
    print(f"Built {DB.relative_to(PROJECT_ROOT)}")


if __name__ == "__main__":
    main()
