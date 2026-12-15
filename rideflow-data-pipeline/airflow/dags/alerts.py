"""Alerting helpers for the RideFlow DAG.

Posts to Slack when SLACK_WEBHOOK_URL is set (an "Incoming Webhook" URL);
otherwise the message is only written to the task log, so the DAG still runs
without any Slack setup.
"""
import os

import requests


def send_slack(text: str) -> bool:
    """Send a message to Slack. Returns True if it was delivered."""
    url = os.environ.get("SLACK_WEBHOOK_URL")
    if not url:
        print(f"[alert - no SLACK_WEBHOOK_URL set, logging only] {text}")
        return False
    try:
        response = requests.post(url, json={"text": text}, timeout=10)
        response.raise_for_status()
        return True
    except requests.RequestException as exc:  # never let alerting crash the pipeline
        print(f"[alert] Slack delivery failed ({exc}). Message was: {text}")
        return False


def alert_on_failure(context) -> None:
    """Airflow on_failure_callback: fires for any task that fails after its retries."""
    ti = context["task_instance"]
    send_slack(
        f":rotating_light: RideFlow pipeline failure\n"
        f"DAG: {ti.dag_id} | Task: {ti.task_id} | Run: {context.get('run_id')}\n"
        f"Try {ti.try_number}; see the task log in Airflow for details."
    )
