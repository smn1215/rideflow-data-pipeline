"""
RideFlow — load the CSV and JSON sources into the Snowflake Bronze layer.

Does what the worksheet in sql/snowflake_bronze_setup.sql (section 4) does by
hand, but repeatable: PUT each file to the internal stage, TRUNCATE the target
table, COPY INTO it with the audit column (_source_file), then count rows.

Re-running is safe: each table is reloaded from scratch, so there are no
duplicates. Business logic does not belong here; cleaning happens in dbt (Silver).

Prerequisite: run sql/snowflake_bronze_setup.sql once to create the stage,
file formats and Bronze tables.

Run standalone:
    python ingestion/load_bronze_files.py [path/to/data]

Or import load_files_to_bronze() from an Airflow task.
"""
import os
import sys
from pathlib import Path

from load_to_snowflake import get_connection

DEFAULT_DATA_DIR = Path(__file__).resolve().parent.parent / "data"

# table -> (file name, file format, COPY column list, SELECT list)
SOURCES = {
    "bronze_riders": (
        "riders.csv", "ff_csv",
        "rider_id, full_name, email, city_code, country, signup_date, membership_plan, is_active, _source_file",
        "$1,$2,$3,$4,$5,$6,$7,$8, METADATA$FILENAME",
    ),
    "bronze_drivers": (
        "drivers.csv", "ff_csv",
        "driver_id, full_name, city_code, onboard_date, rating, status, _source_file",
        "$1,$2,$3,$4,$5,$6, METADATA$FILENAME",
    ),
    "bronze_vehicles": (
        "vehicles.csv", "ff_csv",
        "vehicle_id, vehicle_type, city_code, assigned_driver_id, in_service, _source_file",
        "$1,$2,$3,$4,$5, METADATA$FILENAME",
    ),
    "bronze_payments": (
        "payments.csv", "ff_csv",
        "payment_id, trip_id, rider_id, amount_usd, currency, payment_method, paid_at, status, _source_file",
        "$1,$2,$3,$4,$5,$6,$7,$8, METADATA$FILENAME",
    ),
    "bronze_trip_events": (
        "trips_events.json", "ff_json",
        "raw, _source_file",
        "$1, METADATA$FILENAME",
    ),
}


def load_files_to_bronze(data_dir: Path = DEFAULT_DATA_DIR) -> dict[str, int]:
    """Stage and load every source file. Returns {table_name: row_count}."""
    data_dir = Path(data_dir)
    missing = [f for f, *_ in SOURCES.values() if not (data_dir / f).exists()]
    if missing:
        sys.exit(f"Missing source files in {data_dir}: {', '.join(missing)}")

    counts: dict[str, int] = {}
    conn = get_connection()
    try:
        cur = conn.cursor()
        for table, (filename, file_format, columns, select_list) in SOURCES.items():
            path = (data_dir / filename).resolve().as_posix()

            # AUTO_COMPRESS=FALSE keeps the staged name equal to the file name.
            cur.execute(f"PUT 'file://{path}' @rideflow_stage AUTO_COMPRESS=FALSE OVERWRITE=TRUE")
            cur.execute(f"TRUNCATE TABLE {table}")
            cur.execute(
                f"""
                COPY INTO {table} ({columns})
                FROM (
                    SELECT {select_list}
                    FROM @rideflow_stage/{filename} (FILE_FORMAT => {file_format})
                )
                FORCE = TRUE
                """
            )
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            counts[table] = cur.fetchone()[0]
            print(f"  {table}: {counts[table]} rows from {filename}")
        conn.commit()
    finally:
        conn.close()
    return counts


if __name__ == "__main__":
    folder = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(os.environ.get("RIDEFLOW_DATA_DIR", DEFAULT_DATA_DIR))
    print(f"Loading source files from {folder} into Bronze...")
    result = load_files_to_bronze(folder)
    print(f"Done. Loaded {sum(result.values())} rows across {len(result)} tables.")
