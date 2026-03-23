"""
Error tracking integration (Sentry-style).

Captures and reports exceptions from pipeline operators
to an external error tracking service with contextual tags
(DAG ID, task, environment, data source).
"""
import logging
import os

try:
    import sentry_sdk
    SENTRY_AVAILABLE = True
except ImportError:
    SENTRY_AVAILABLE = False


def init_error_tracking():
    """Initialize Sentry SDK from environment variable."""
    if not SENTRY_AVAILABLE:
        logging.warning("sentry_sdk not installed, error tracking disabled")
        return

    dsn = os.environ.get("SENTRY_DSN")
    if dsn:
        sentry_sdk.init(
            dsn=dsn,
            environment=os.environ.get("ENVIRONMENT", "dev"),
            traces_sample_rate=0.1,
        )
        logging.info("Sentry error tracking initialized")


def capture_pipeline_error(
    error: Exception,
    dag_id: str = None,
    task_id: str = None,
    data_source: str = None,
):
    """Capture a pipeline error with contextual tags."""
    if not SENTRY_AVAILABLE:
        logging.error(f"Pipeline error (untracked): {error}")
        return

    with sentry_sdk.push_scope() as scope:
        if dag_id:
            scope.set_tag("dag_id", dag_id)
        if task_id:
            scope.set_tag("task_id", task_id)
        if data_source:
            scope.set_tag("data_source", data_source)
        scope.set_tag("component", "data_pipeline")
        sentry_sdk.capture_exception(error)


def send_validation_alert(
    source_name: str,
    validation_result: dict,
    severity: str = "warning",
):
    """Send a data validation failure to error tracking."""
    if not SENTRY_AVAILABLE:
        return

    with sentry_sdk.push_scope() as scope:
        scope.set_tag("source", source_name)
        scope.set_tag("severity", severity)
        scope.set_extra("validation_result", validation_result)
        sentry_sdk.capture_message(
            f"Validation {severity}: {source_name}",
            level=severity,
        )
