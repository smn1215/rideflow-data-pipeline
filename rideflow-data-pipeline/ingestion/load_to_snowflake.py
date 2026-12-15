import os
import sys

import snowflake.connector

from extract_pricing import extract_all_pricing_rules

REQUIRED_ENV_VARS = [
    "SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD",
    "SNOWFLAKE_WAREHOUSE", "SNOWFLAKE_DATABASE", "SNOWFLAKE_SCHEMA",
]

INSERT_SQL = """
    INSERT INTO bronze_pricing_rules
        (city_code, vehicle_type, base_fare_usd, per_minute_usd, per_km_usd,
         effective_date, _source_file)
    VALUES (%(city_code)s, %(vehicle_type)s, %(base_fare_usd)s, %(per_minute_usd)s,
            %(per_km_usd)s, %(effective_date)s, %(_source_file)s)
"""


def get_connection():
    missing = [v for v in REQUIRED_ENV_VARS if not os.environ.get(v)]
    if missing:
        sys.exit(f"Missing required environment variables: {', '.join(missing)}")

    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"],
    )


def load_pricing_rules(rows: list[dict]) -> int:
    """Insert extracted rows into bronze_pricing_rules. Returns rows inserted."""
    for row in rows:
        row["_source_file"] = "pricing_api"

    conn = get_connection()
    try:
        cur = conn.cursor()
        # Clear old rows first so re-runs don't duplicate (simple idempotency
        # for Bronze; real dedup logic belongs in Silver).
        cur.execute("DELETE FROM bronze_pricing_rules WHERE _source_file = 'pricing_api'")
        cur.executemany(INSERT_SQL, rows)
        conn.commit()
        return cur.rowcount
    finally:
        conn.close()


def verify_row_count() -> int:
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM bronze_pricing_rules")
        return cur.fetchone()[0]
    finally:
        conn.close()


if __name__ == "__main__":
    print("Extracting pricing rules from API...")
    rows = extract_all_pricing_rules()
    print(f"Extracted {len(rows)} rows. Loading into Snowflake...")

    inserted = load_pricing_rules(rows)
    print(f"Inserted {inserted} rows into bronze_pricing_rules.")

    total = verify_row_count()
    print(f"Verification query: bronze_pricing_rules now has {total} total rows.")