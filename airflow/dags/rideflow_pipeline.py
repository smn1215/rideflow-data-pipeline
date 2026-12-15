r"""
RideFlow orchestrated pipeline

    extract_pricing -> load_bronze -> quality_gate --+--> validate_expectations -> run_dbt_build --+--> finish
                                                      \--> send_alert ------------------------------/

  extract_pricing         pull every page of the pricing REST API (follows next_page)
  load_bronze             PUT + COPY the CSV/JSON files, insert the API rows, push row counts to XCom
  quality_gate (branch)   continue only if rows were loaded and no Bronze table is empty
  validate_expectations   Great Expectations suites on Bronze (fails the run if any check fails)
  run_dbt_build           dbt source freshness, then dbt build: Silver + Gold models, snapshot, seeds, all tests
  send_alert              Slack alert when the gate stops the pipeline
  Any task failing (after its retry) also triggers the Slack alert via on_failure_callback.
"""
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

from alerts import alert_on_failure, send_slack

# Make the ingestion scripts importable (mounted at this path by docker-compose).
sys.path.insert(0, "/opt/airflow/ingestion")

default_args = {
    "owner": "rideflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": alert_on_failure,
}


# ---------------------------------------------------------------------------
# Task callables
# ---------------------------------------------------------------------------
def extract_pricing(**context):
    from extract_pricing import extract_all_pricing_rules

    rows = extract_all_pricing_rules()
    print(f"Extracted {len(rows)} pricing rules from the API.")
    context["ti"].xcom_push(key="pricing_rows", value=rows)  # 20 small rows, fine for XCom
    context["ti"].xcom_push(key="pricing_rows_extracted", value=len(rows))


def load_bronze(**context):
    from load_bronze_files import load_files_to_bronze
    from load_to_snowflake import load_pricing_rules, verify_row_count

    ti = context["ti"]

    table_counts = load_files_to_bronze("/opt/airflow/data")

    pricing_rows = ti.xcom_pull(task_ids="extract_pricing", key="pricing_rows") or []
    load_pricing_rules(pricing_rows)
    table_counts["bronze_pricing_rules"] = verify_row_count()

    total = sum(table_counts.values())
    print(f"Bronze load complete: {total} rows across {len(table_counts)} tables: {table_counts}")
    ti.xcom_push(key="bronze_rows_loaded", value=total)
    ti.xcom_push(key="bronze_table_counts", value=table_counts)


def evaluate_gate(rows_loaded, table_counts) -> tuple[bool, str]:
    """Pure decision logic for the quality gate (easy to unit test)."""
    if not rows_loaded or int(rows_loaded) <= 0:
        return False, "Zero rows were loaded into Bronze."
    empty = sorted(table for table, count in (table_counts or {}).items() if not count)
    if empty:
        return False, f"Bronze tables are empty: {', '.join(empty)}."
    return True, "All Bronze tables loaded."


def check_quality_gate(**context):
    ti = context["ti"]
    rows_loaded = ti.xcom_pull(task_ids="load_bronze", key="bronze_rows_loaded")
    table_counts = ti.xcom_pull(task_ids="load_bronze", key="bronze_table_counts")
    print(f"Quality gate: rows_loaded={rows_loaded}, table_counts={table_counts}")

    ok, reason = evaluate_gate(rows_loaded, table_counts)
    ti.xcom_push(key="gate_reason", value=reason)
    return "validate_expectations" if ok else "send_alert"


def trigger_alert(**context):
    reason = context["ti"].xcom_pull(task_ids="quality_gate", key="gate_reason")
    message = f":rotating_light: RideFlow quality gate FAILED. {reason} The pipeline was halted before dbt ran."
    print(message)
    send_slack(message)


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id="rideflow_orchestrated_pipeline",
    default_args=default_args,
    description="Ingest (CSV + JSON + API) -> Bronze -> quality gate -> Great Expectations -> dbt Silver/Gold",
    schedule="0 4 * * *",  # daily at 04:00 UTC, leaving time to finish before the 06:00 SLA
    start_date=datetime(2026, 1, 1),
    catchup=False,
    dagrun_timeout=timedelta(hours=2),
    tags=["rideflow", "medallion"],
) as dag:

    extract_pricing_task = PythonOperator(task_id="extract_pricing", python_callable=extract_pricing)

    load_bronze_task = PythonOperator(task_id="load_bronze", python_callable=load_bronze)

    quality_gate_task = BranchPythonOperator(task_id="quality_gate", python_callable=check_quality_gate)

    validate_task = BashOperator(
        task_id="validate_expectations",
        bash_command="python /opt/airflow/dags/validate_expectations.py --source snowflake",
    )

    run_dbt_task = BashOperator(
        task_id="run_dbt_build",
        bash_command=(
            "cd /opt/airflow/rideflow_dbt && "
            "dbt source freshness --profiles-dir . && "
            "dbt build --profiles-dir ."
        ),
    )

    alert_task = PythonOperator(task_id="send_alert", python_callable=trigger_alert)

    finish = EmptyOperator(task_id="finish", trigger_rule="none_failed_min_one_success")

    extract_pricing_task >> load_bronze_task >> quality_gate_task
    quality_gate_task >> validate_task >> run_dbt_task >> finish
    quality_gate_task >> alert_task >> finish
