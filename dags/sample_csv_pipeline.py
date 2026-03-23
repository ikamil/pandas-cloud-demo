"""
Sample DAG: CSV Platform Data Pipeline

Demonstrates ingesting large CSV files from an ad platform:
  - Uses S3 Select for server-side filtering (reduces data transfer)
  - Processes impressions and spend data separately
  - Merges results and loads to Snowflake
  - Parallel branches for independent metric types

This pattern is used for social media and ad platform data
where vendors deliver large CSV exports to S3.
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.dummy_operator import DummyOperator

import dags.constants as const
from pipeline.extractors.csv_extractor import CSVPlatformExtractor, PLATFORM_MEASURES
from pipeline.operators.category_map_operator import CategoryMapOperator
from pipeline.operators.extract_operator import DataExtractOperator
from pipeline.delivery.create_table_from_s3 import CreateTableFromS3SnowflakeOperator
from pipeline.validation.source_validation_operator import SourceDataValidationOperator

ROOT = "social_platform"

# Sample category mapping (sanitized)
PLATFORM_CATEGORIES = {
    "Category Alpha": "CAT-A",
    "Category Beta": "CAT-B",
    "Category Gamma": "CAT-C",
    "Category Delta": "CAT-D",
}

default_args = {
    "owner": "data_team",
    "start_date": datetime(2024, 1, 1),
    "depends_on_past": False,
    "retries": 1,
    "schedule_interval": None,
    "s3_conn_id": const.S3_CONNECTION_ID,
    "snowflake_conn_id": const.SNOWFLAKE_PIPELINE_CONN_ID,
    "database": const.PIPELINE_DB,
}

with DAG(
    dag_id=ROOT,
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
) as dag:

    start = DummyOperator(task_id="start")
    merge = DummyOperator(task_id="merge_metrics")
    done = DummyOperator(task_id="done")

    # --- Parallel extraction branches ---
    # Impressions and Spend files are processed independently

    for metric_type in ["imp", "spd"]:
        extract = DataExtractOperator(
            task_id=f"extract_{metric_type}",
            src_bucket_name=const.DATA_LAKE_BUCKET,
            dest_bucket_name=const.PIPELINE_BUCKET,
            src_key_prefix=f"{ROOT}/{metric_type}/",
            dest_key_prefix=f"{ROOT}/stage1/{metric_type}/",
            extractor=CSVPlatformExtractor(metric_type=metric_type),
        )

        validate = SourceDataValidationOperator(
            task_id=f"validate_{metric_type}",
            s3_conn_id=const.S3_CONNECTION_ID,
            src_bucket_name=const.PIPELINE_BUCKET,
            validation_config=f"{ROOT}_{metric_type}.json",
            ge_src_key_prefix=f"{ROOT}/stage1/{metric_type}/",
        )

        start >> extract >> validate >> merge

    # --- Post-merge processing ---
    map_categories = CategoryMapOperator(
        task_id="map_categories",
        s3_conn_id=const.S3_CONNECTION_ID,
        src_bucket_name=const.PIPELINE_BUCKET,
        dest_bucket_name=const.PIPELINE_BUCKET,
        src_key_prefix=f"{ROOT}/stage1/",
        dest_key_prefix=f"{ROOT}/stage2/",
        category_map=PLATFORM_CATEGORIES,
        key_columns=["region_code", "week", "category", "sub_category", "campaign"],
        measure_columns=PLATFORM_MEASURES,
    )

    load_to_sf = CreateTableFromS3SnowflakeOperator(
        task_id="load_to_snowflake",
        s3_conn_id=const.S3_CONNECTION_ID,
        s3_prefix=f"{ROOT}/stage2",
        table_name=ROOT.upper(),
        file_pattern=".*[.]csv[.]gz",
    )

    merge >> map_categories >> load_to_sf >> done
