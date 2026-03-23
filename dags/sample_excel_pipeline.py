"""
Sample DAG: Excel Report Ingestion Pipeline

Demonstrates the full ETL flow for Excel-based data sources:
  1. Extract data from Excel files in S3 (data lake)
  2. Validate source data quality (Great Expectations)
  3. Map raw categories to standard codes
  4. Distribute national metrics to regional level
  5. Create Snowflake schema/stage/format
  6. Load processed data into Snowflake (COPY INTO)
  7. Validate loaded data in Snowflake

This is a "classic" pipeline pattern used for vendor reports
delivered as Excel workbooks.
"""
from datetime import datetime
from functools import partial

from airflow import DAG
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator

import dags.constants as const
from pipeline.decorators import OverrideArgs, From
from pipeline.delivery.create_file_format import CreateFileFormatSnowflakeOperator
from pipeline.delivery.create_schema import CreateSchemaSnowflakeOperator
from pipeline.delivery.create_stage import CreateStageSnowflakeOperator
from pipeline.delivery.create_table_from_s3 import CreateTableFromS3SnowflakeOperator
from pipeline.delivery.utils import get_delivery_schema
from pipeline.extractors.excel_extractor import ExcelReportExtractor, CATEGORY_CODES, ROOT
from pipeline.operators.category_map_operator import CategoryMapOperator
from pipeline.operators.extract_operator import DataExtractOperator
from pipeline.operators.geo_distribution_operator import NationalToRegionalOperator
from pipeline.validation.source_validation_operator import SourceDataValidationOperator
from pipeline.validation.warehouse_validation_operator import WarehouseValidationOperator

default_args = {
    "owner": "data_team",
    "start_date": datetime(2024, 1, 1),
    "depends_on_past": False,
    "retries": 0,
    "schedule_interval": None,
    "s3_conn_id": const.S3_CONNECTION_ID,
    "snowflake_conn_id": const.SNOWFLAKE_PIPELINE_CONN_ID,
    "database": const.PIPELINE_DB,
    "delivery_database": const.REPORTING_DB,
    "data_version": "2024/Q1/V1",
    "s3_bucket": const.PIPELINE_BUCKET,
    "storage_integration": const.SF_STORAGE_INTEGRATION,
    "src_key_prefix": f"{ROOT}/DEV/",
    "dest_key_prefix": f"{ROOT}/DEV/",
}


def resolve_sf_var(var_type, **context):
    """Resolve Snowflake schema/database from Airflow Variables at runtime."""
    if var_type == "schema":
        return get_delivery_schema(
            Variable.get("DELIVERY_VERSION", default_args["data_version"])
        )
    if var_type == "database":
        return Variable.get("DELIVERY_DATABASE", default_var=const.REPORTING_DB)


with DAG(
    dag_id=ROOT, default_args=default_args, schedule_interval=None
) as dag:

    start = DummyOperator(task_id=f"{ROOT}_start")
    done = DummyOperator(task_id=f"{ROOT}_done")

    # --- Pipeline chain ---
    # Each ">>" defines a dependency: task A >> task B means B runs after A

    start >> DataExtractOperator(
        task_id=f"extract_{ROOT}_data",
        src_bucket_name=const.DATA_LAKE_BUCKET,
        dest_bucket_name=const.PIPELINE_BUCKET,
        src_key_prefix=f"{ROOT}/",
        dest_key_prefix=f"{ROOT}/stage1/",
        extractor=ExcelReportExtractor(),

    ) >> SourceDataValidationOperator(
        task_id=f"validate_{ROOT}_source_data",
        s3_conn_id=const.S3_CONNECTION_ID,
        src_bucket_name=const.PIPELINE_BUCKET,
        validation_config=f"{ROOT}.json",
        ge_src_key_prefix=f"{ROOT}/stage1/",
        build_datadocs=False,

    ) >> CategoryMapOperator(
        task_id=f"map_categories_{ROOT}",
        src_bucket_name=const.PIPELINE_BUCKET,
        dest_bucket_name=const.PIPELINE_BUCKET,
        src_key_prefix=f"{ROOT}/stage1",
        dest_key_prefix=f"{ROOT}/stage2",
        category_map=CATEGORY_CODES,
        key_columns=ExcelReportExtractor.keys,
        measure_columns=ExcelReportExtractor.measure,
        split_categories=False,

    ) >> NationalToRegionalOperator(
        src_key_prefix=f"{ROOT}/stage2/",
        dest_key_prefix=f"{ROOT}/stage3/",
        task_id=f"national_to_regional_{ROOT}",
        s3_conn_id=const.S3_CONNECTION_ID,
        src_bucket_name=const.PIPELINE_BUCKET,
        dest_bucket_name=const.PIPELINE_BUCKET,
        key_columns=["category_code", "week", "region_code"],
        measure_columns=ExcelReportExtractor.measure,
        round_decimals=6,

    ) >> OverrideArgs(
        schema=From.f(partial(resolve_sf_var, "schema")),
        database=From.f(partial(resolve_sf_var, "database")),
    )(CreateSchemaSnowflakeOperator)(
        task_id="create_schema",

    ) >> OverrideArgs(
        schema=From.f(partial(resolve_sf_var, "schema")),
        database=From.f(partial(resolve_sf_var, "database")),
    )(CreateFileFormatSnowflakeOperator)(
        task_id="create_file_format",

    ) >> OverrideArgs(
        schema=From.f(partial(resolve_sf_var, "schema")),
        database=From.f(partial(resolve_sf_var, "database")),
    )(CreateStageSnowflakeOperator)(
        stage_name=const.PIPELINE_STAGE,
        task_id="create_stage",
        s3_conn_id=const.S3_CONNECTION_ID,
        storage_integration=const.SF_STORAGE_INTEGRATION,

    ) >> OverrideArgs(
        schema=From.f(partial(resolve_sf_var, "schema")),
        database=From.f(partial(resolve_sf_var, "database")),
    )(CreateTableFromS3SnowflakeOperator)(
        s3_prefix=f"{ROOT}/stage3",
        stage_name=const.PIPELINE_STAGE,
        task_id="load_to_snowflake",
        table_name=ROOT.upper(),
        s3_conn_id=const.S3_CONNECTION_ID,
        file_pattern=".*[.]csv[.]gz",
        filename_column=None,
        filename_transformation=None,

    ) >> OverrideArgs(
        schema=From.f(partial(resolve_sf_var, "schema")),
        database=From.f(partial(resolve_sf_var, "database")),
    )(WarehouseValidationOperator)(
        task_id=f"validate_warehouse_{ROOT}",
        validation_config=f"{ROOT}.json",
        sf_conn_id=const.SNOWFLAKE_PIPELINE_CONN_ID,

    ) >> done
