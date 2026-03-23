"""
Sample DAG: Delivery Layer - Pivot Table Generation

Demonstrates the final delivery/reporting layer:
  1. Aggregate all source tables into a unified metrics table
  2. Create pivot tables at different granularities
  3. Grant access to reporting roles
  4. Export results back to S3 for external consumption

This is the "last mile" of the pipeline - making processed data
available for analysts, dashboards, and report generators.
"""
from datetime import datetime
from functools import partial

from airflow import DAG
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.contrib.operators.snowflake_operator import SnowflakeOperator

import dags.constants as const
from pipeline.delivery.utils import read_sql, get_delivery_schema
from pipeline.decorators import OverrideArgs, From

ROOT = "delivery_pipeline"

default_args = {
    "owner": "data_team",
    "start_date": datetime(2024, 1, 1),
    "depends_on_past": False,
    "retries": 0,
    "schedule_interval": None,
    "snowflake_conn_id": const.SNOWFLAKE_PIPELINE_CONN_ID,
}


def resolve_schema(**context):
    version = Variable.get("DELIVERY_VERSION", "2024/Q1/V1")
    return get_delivery_schema(version)


with DAG(
    dag_id=ROOT,
    default_args=default_args,
    schedule_interval=None,
) as dag:

    start = DummyOperator(task_id="start")
    done = DummyOperator(task_id="done")

    # --- Step 1: Aggregate all media sources ---
    aggregate = SnowflakeOperator(
        task_id="aggregate_all_metrics",
        sql=read_sql(
            "aggregate_metrics.sql",
            database=const.REPORTING_DB,
            schema="{{ var.value.DELIVERY_SCHEMA }}",
        ),
    )

    # --- Step 2: Create pivot tables at different levels ---
    pivot_levels = ["category", "portfolio", "sector"]

    pivot_tasks = []
    for level in pivot_levels:
        pivot = SnowflakeOperator(
            task_id=f"create_pivot_{level}",
            sql=read_sql(
                "create_pivot_table.sql",
                database=const.REPORTING_DB,
                schema="{{ var.value.DELIVERY_SCHEMA }}",
                table_name=f"PIVOT_{level.upper()}",
                source_table="_UNIFIED_METRICS",
            ),
        )
        pivot_tasks.append(pivot)

    # --- Step 3: Grant access ---
    grant_access = SnowflakeOperator(
        task_id="grant_reporting_access",
        sql=f"""
            GRANT USAGE ON DATABASE "{const.REPORTING_DB}" TO ROLE ANALYST_ROLE;
            GRANT USAGE ON SCHEMA "{const.REPORTING_DB}"."{{{{ var.value.DELIVERY_SCHEMA }}}}" TO ROLE ANALYST_ROLE;
            GRANT SELECT ON ALL TABLES IN SCHEMA "{const.REPORTING_DB}"."{{{{ var.value.DELIVERY_SCHEMA }}}}" TO ROLE ANALYST_ROLE;
        """,
    )

    # --- Step 4: Export to S3 ---
    export_to_s3 = SnowflakeOperator(
        task_id="export_results_to_s3",
        sql=f"""
            COPY INTO @{const.PIPELINE_STAGE}/exports/unified_metrics/
            FROM "{const.REPORTING_DB}"."{{{{ var.value.DELIVERY_SCHEMA }}}}"."_UNIFIED_METRICS"
            FILE_FORMAT = (TYPE = 'PARQUET')
            OVERWRITE = TRUE;
        """,
    )

    # --- Wire dependencies ---
    start >> aggregate
    for pivot in pivot_tasks:
        aggregate >> pivot
    for pivot in pivot_tasks:
        pivot >> grant_access
    grant_access >> export_to_s3 >> done
