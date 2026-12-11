"""Delta CHECK constraints: the table itself refuses rows that break these rules.

Checks in checks.py look at data after it's written; constraints stop bad data from being
written at all. Applying them is idempotent (an existing constraint is left as is).
"""

from pyspark.sql import SparkSession

EVENTS_CONSTRAINTS = {
    "price_positive": "price > 0",
    "event_type_valid": "event_type IN ('view', 'cart', 'purchase')",
    "session_not_blank": "length(user_session) > 0",
}

SESSIONS_CONSTRAINTS = {
    "duration_not_negative": "duration_seconds >= 0",
    "end_after_start": "session_end >= session_start",
    "counts_add_up": "n_events = n_views + n_carts + n_purchases",
    "revenue_not_negative": "revenue >= 0",
    "converted_means_purchase": "is_converted = (n_purchases > 0)",
}


def existing_constraints(spark: SparkSession, table: str) -> set[str]:
    props = spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
    prefix = "delta.constraints."
    return {r.key[len(prefix):] for r in props if r.key.startswith(prefix)}


def apply_constraints(spark: SparkSession, table: str, constraints: dict[str, str]) -> list[str]:
    """Add any missing constraints. Returns the names that were added."""
    have = existing_constraints(spark, table)
    added = []
    for name, expr in constraints.items():
        if name.lower() not in have:
            spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT {name} CHECK ({expr})")
            added.append(name)
    return added
