"""
RideFlow — Great Expectations data-quality gate for the Bronze layer.

Runs two expectation suites and exits non-zero if any expectation fails, so the
Airflow task fails (and the failure alert fires) before dbt builds Silver/Gold.

  trips     (key table: bronze_trip_events, flattened from the JSON VARIANT)
            keys present and unique, categorical values known, numeric ranges sane
  payments  (bronze_payments is intentionally dirty and repaired in Silver, so only
            the loose checks that protect against a broken extract are applied:
            ids present, and no more than 5% null amounts)

Usage:
    python validate_expectations.py                       # read from Snowflake Bronze
    python validate_expectations.py --source local        # read from ../../data (no Snowflake needed)
    python validate_expectations.py --source local --data-dir /path/to/other/data
"""
import argparse
import json
import sys
from pathlib import Path

import great_expectations as gx
import great_expectations.expectations as gxe
import pandas as pd
from great_expectations.data_context.types.base import ProgressBarsConfig

DEFAULT_DATA_DIR = Path(__file__).resolve().parents[2] / "data"

TRIP_STATUSES = ["completed", "cancelled_rider", "cancelled_driver", "no_show"]
CITY_CODES = ["NYC", "SFO", "LON", "BER", "BLR"]
VEHICLE_TYPES = ["scooter", "ebike", "car_economy", "car_premium"]

TRIPS_SQL = """
    SELECT
        raw:trip.trip_id::number             AS trip_id,
        raw:trip.rider_id::number            AS rider_id,
        raw:trip.city_code::string           AS city_code,
        raw:trip.vehicle_type::string        AS vehicle_type,
        LOWER(TRIM(raw:trip.status::string)) AS status,
        raw:trip.duration_min::number        AS duration_min,
        raw:trip.distance_km::float          AS distance_km,
        raw:trip.surge_multiplier::float     AS surge_multiplier
    FROM bronze_trip_events
"""
PAYMENTS_SQL = "SELECT payment_id, trip_id, TRY_TO_DECIMAL(amount_usd, 10, 2) AS amount_usd FROM bronze_payments"


# ----------------------------------------------------------------------------
# Loading
# ----------------------------------------------------------------------------
def _numeric(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    for col in columns:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def load_local(data_dir: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    events = [json.loads(line) for line in (data_dir / "trips_events.json").read_text().splitlines() if line.strip()]
    trips = pd.json_normalize(events).rename(columns=lambda c: c.replace("trip.", ""))
    trips["status"] = trips["status"].str.strip().str.lower()
    trips = trips[["trip_id", "rider_id", "city_code", "vehicle_type", "status",
                   "duration_min", "distance_km", "surge_multiplier"]]
    payments = pd.read_csv(data_dir / "payments.csv")[["payment_id", "trip_id", "amount_usd"]]
    payments = _numeric(payments, ["amount_usd"])
    return trips, payments


def load_snowflake() -> tuple[pd.DataFrame, pd.DataFrame]:
    # Imported here so --source local works without the Snowflake connector.
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ingestion"))
    sys.path.insert(0, "/opt/airflow/ingestion")  # location inside the Airflow containers
    from load_to_snowflake import get_connection

    def query(sql: str) -> pd.DataFrame:
        conn = get_connection()
        try:
            cur = conn.cursor()
            cur.execute(sql)
            columns = [c[0].lower() for c in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=columns)
        finally:
            conn.close()

    trips = _numeric(query(TRIPS_SQL), ["trip_id", "rider_id", "duration_min", "distance_km", "surge_multiplier"])
    payments = _numeric(query(PAYMENTS_SQL), ["payment_id", "trip_id", "amount_usd"])
    return trips, payments


# ----------------------------------------------------------------------------
# Expectations
# ----------------------------------------------------------------------------
def trips_suite() -> list:
    return [
        gxe.ExpectTableRowCountToBeBetween(min_value=1),
        gxe.ExpectColumnValuesToNotBeNull(column="trip_id"),
        gxe.ExpectColumnValuesToBeUnique(column="trip_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="rider_id"),
        gxe.ExpectColumnValuesToBeInSet(column="status", value_set=TRIP_STATUSES),
        gxe.ExpectColumnValuesToBeInSet(column="city_code", value_set=CITY_CODES),
        gxe.ExpectColumnValuesToBeInSet(column="vehicle_type", value_set=VEHICLE_TYPES),
        gxe.ExpectColumnValuesToBeBetween(column="distance_km", min_value=0, max_value=100),
        gxe.ExpectColumnValuesToBeBetween(column="duration_min", min_value=0, max_value=600),
        gxe.ExpectColumnValuesToBeBetween(column="surge_multiplier", min_value=1.0, max_value=5.0),
    ]


def payments_suite() -> list:
    return [
        gxe.ExpectTableRowCountToBeBetween(min_value=1),
        gxe.ExpectColumnValuesToNotBeNull(column="payment_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="trip_id"),
        # ~2% of amounts are null in the source and repaired/dropped in Silver.
        # A null-heavy file (more than 5% missing) means the extract itself is broken.
        gxe.ExpectColumnValuesToNotBeNull(column="amount_usd", mostly=0.95),
    ]


# ----------------------------------------------------------------------------
# Running
# ----------------------------------------------------------------------------
def run_suite(name: str, df: pd.DataFrame, expectations: list) -> list[dict]:
    context = gx.get_context(mode="ephemeral")
    context.variables.progress_bars = ProgressBarsConfig(globally=False)  # keep Airflow logs clean
    asset = context.data_sources.add_pandas(f"{name}_source").add_dataframe_asset(f"{name}_asset")
    batch = asset.add_batch_definition_whole_dataframe(f"{name}_batch").get_batch(
        batch_parameters={"dataframe": df}
    )

    outcomes = []
    for expectation in expectations:
        result = batch.validate(expectation)
        config = result.expectation_config
        label = config.type
        if config.kwargs.get("column"):
            label += f"({config.kwargs['column']})"
        outcomes.append({"suite": name, "check": label, "success": bool(result.success)})
        print(f"  [{'PASS' if result.success else 'FAIL'}] {name}: {label}")
    return outcomes


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", choices=["snowflake", "local"], default="snowflake")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    args = parser.parse_args()

    print(f"Running Great Expectations checks (source: {args.source})")
    trips, payments = load_local(args.data_dir) if args.source == "local" else load_snowflake()
    print(f"  trips: {len(trips)} rows | payments: {len(payments)} rows")

    outcomes = run_suite("trips", trips, trips_suite()) + run_suite("payments", payments, payments_suite())

    failed = [o for o in outcomes if not o["success"]]
    print("-" * 60)
    if failed:
        print(f"FAILED: {len(failed)} of {len(outcomes)} expectations did not pass:")
        for o in failed:
            print(f"  - {o['suite']}: {o['check']}")
        return 1
    print(f"SUCCESS: all {len(outcomes)} expectations passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
