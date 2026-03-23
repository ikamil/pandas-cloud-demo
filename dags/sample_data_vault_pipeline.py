"""
Sample DAG: Data Vault Loading Pipeline

Demonstrates loading data into a Data Vault 2.0 schema:
  - Hub tables (business entities: categories, campaigns, platforms)
  - Link tables (relationships between hubs)
  - Satellite tables (time-variant descriptive data)

Uses YAML configuration files to define the mapping between
source columns and Data Vault structures. The DataVaultOperator
reads the config and generates Snowflake SQL dynamically.

This pattern separates raw data integration from business rules,
making the warehouse more agile and auditable.
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.s3_key_sensor import S3KeySensor

import dags.constants as const
from dags.operators.data_vault_operator import DataVaultOperator
from pipeline.operators.extract_operator import DataExtractOperator
from pipeline.extractors.multi_sheet_extractor import (
    read_multi_channel_file, ALL_KEYS, ALL_MEASURES,
)
from pipeline.validation.source_validation_operator import SourceDataValidationOperator

ROOT = "retail_media"
DV_ROOT = f"{const.DATA_VAULT_ROOT_FOLDER}/{ROOT}"

default_args = {
    "owner": "data_team",
    "start_date": datetime(2024, 1, 1),
    "depends_on_past": False,
    "retries": 0,
    "schedule_interval": None,
    "s3_conn_id": const.S3_CONNECTION_ID,
    "snowflake_conn_id": const.SNOWFLAKE_DV_CONN_ID,
    "database": const.DATA_VAULT_DB,
}

with DAG(
    dag_id=f"{ROOT}_data_vault",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
) as dag:

    start = DummyOperator(task_id="start")
    done = DummyOperator(task_id="done")

    # --- Step 1: Monitor S3 for new source files ---
    wait_for_files = S3KeySensor(
        task_id="wait_for_source_files",
        bucket_name=const.DATA_LAKE_BUCKET,
        bucket_key=f"{ROOT}/to_process/*",
        aws_conn_id=const.AWS_CONNECTION_ID,
        poke_interval=300,
        timeout=3600,
        soft_fail=True,
    )

    # --- Step 2: Validate source data ---
    validate_source = SourceDataValidationOperator(
        task_id="validate_source",
        s3_conn_id=const.S3_CONNECTION_ID,
        src_bucket_name=const.DATA_LAKE_BUCKET,
        validation_config=f"{ROOT}_source.json",
        ge_src_key_prefix=f"{ROOT}/to_process/",
        hard_fail=True,
    )

    # --- Step 3: Load into Data Vault (Hub, Link, Satellite) ---
    # Each channel (display, search, video) gets its own DV config

    channels = ["display", "search", "video"]
    dv_tasks = []

    for channel in channels:
        load_dv = DataVaultOperator(
            task_id=f"load_dv_{channel}",
            snowflake_conn_id=const.SNOWFLAKE_DV_CONN_ID,
            config_file=f"{ROOT}_{channel}.yaml",
            stage=const.S3_STAGE,
            stage_path=f"{DV_ROOT}/{channel}/",
            pattern=f".*{channel}.*[.]csv[.]gz",
            file_format="pipeline_csv",
            database=const.DATA_VAULT_DB,
            schema=const.DATA_VAULT_SCHEMA,
        )
        dv_tasks.append(load_dv)

    # --- Wire dependencies ---
    start >> wait_for_files >> validate_source
    for task in dv_tasks:
        validate_source >> task >> done
