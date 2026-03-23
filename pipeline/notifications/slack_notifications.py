"""
Slack notification module for pipeline alerts.

Sends formatted failure alerts to Slack channels with
contextual information about the failed DAG/task.
"""
import logging
from typing import Optional

from airflow.contrib.operators.slack_webhook_operator import SlackWebhookOperator


# Channel routing: map DAG owner to Slack channel
CHANNEL_MAP = {
    "data_team": "#pipeline-alerts",
    "analytics_team": "#analytics-alerts",
}
DEFAULT_CHANNEL = "#pipeline-alerts"


def send_slack_notification(
    context: dict,
    channel: Optional[str] = None,
    extra_message: str = "",
):
    """Send a failure notification to Slack.

    Extracts task context (DAG ID, task ID, execution date, etc.)
    and formats it into a Slack attachment with color-coded severity.
    """
    task_instance = context.get("task_instance")
    dag_id = task_instance.dag_id if task_instance else "unknown"
    task_id = task_instance.task_id if task_instance else "unknown"
    execution_date = context.get("execution_date", "unknown")
    owner = context.get("dag").owner if context.get("dag") else "unknown"

    # Route to appropriate channel
    if channel is None:
        channel = CHANNEL_MAP.get(owner, DEFAULT_CHANNEL)

    attachment = {
        "color": "danger",
        "title": f"Pipeline Failure: {dag_id}",
        "fields": [
            {"title": "DAG", "value": dag_id, "short": True},
            {"title": "Task", "value": task_id, "short": True},
            {"title": "Execution Date", "value": str(execution_date), "short": True},
            {"title": "Owner", "value": owner, "short": True},
        ],
    }

    if extra_message:
        attachment["text"] = extra_message

    try:
        slack_alert = SlackWebhookOperator(
            task_id="slack_notification",
            http_conn_id="slack_webhook",
            channel=channel,
            attachments=[attachment],
            username="Pipeline Bot",
        )
        slack_alert.execute(context=context)
    except Exception as e:
        logging.error(f"Failed to send Slack notification: {e}")


def on_failure_callback(context):
    """Airflow on_failure_callback that sends Slack alerts."""
    exception = context.get("exception", "")
    send_slack_notification(context, extra_message=str(exception))
