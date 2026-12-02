"""In plugins/ so DAGs can import it without importing another DAG file."""

import logging
import os

import requests

log = logging.getLogger(__name__)


def notify_slack(context):
    """Post a failed task to Slack (called after the last retry)."""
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
    response.raise_for_status()
