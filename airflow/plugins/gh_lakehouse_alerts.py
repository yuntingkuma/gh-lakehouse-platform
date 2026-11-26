"""Shared by the gh-lakehouse DAGs. Lives in plugins/ (on Airflow's import path) so
DAG files can import it without importing another DAG file, which would define that
DAG a second time."""

import logging
import os

import requests

log = logging.getLogger(__name__)


def notify_slack(context):
    """Post a failed task to Slack. Airflow calls it once a task has failed for good,
    after its retries."""
    url = os.environ.get("SLACK_WEBHOOK_URL")
    if not url:
        log.warning("SLACK_WEBHOOK_URL is not set: no alert sent for this failure")
        return
    ti = context["ti"]
    text = (
        f"gh-lakehouse: {ti.dag_id}.{ti.task_id} failed "
        f"(run {context['run_id']}, try {ti.try_number})"
    )
    response = requests.post(url, json={"text": text}, timeout=10)
    # Slack answers 200 "ok"; anything else means the alert didn't arrive. Raising makes
    # Airflow log the failed callback instead of losing it silently.
    response.raise_for_status()
