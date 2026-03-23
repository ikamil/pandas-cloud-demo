"""
Sample DAG: FTP/SFTP Data Ingestion Pipeline

Demonstrates ingesting data from an external vendor's SFTP server:
  1. FTPScanner sensor monitors SFTP for new files
  2. FTPToS3 operator transfers files to S3
  3. Data is converted from vendor format to Parquet
  4. Loaded into Snowflake via external stage

This pattern is used for vendor data delivered via SFTP
(e.g., market research data, sales panel data).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import PythonOperator

import dags.constants as const
from pipeline.connectors.ftp_scanner import FTPScannerSensor
from pipeline.connectors.ftp_to_s3 import FTPToS3Operator
from pipeline.delivery.create_table_from_s3 import CreateTableFromS3SnowflakeOperator

ROOT = "vendor_panel_data"

default_args = {
    "owner": "data_team",
    "start_date": datetime(2024, 1, 1),
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id=ROOT,
    default_args=default_args,
    schedule_interval="0 6 * * 1",  # Weekly on Monday at 6 AM
    catchup=False,
) as dag:

    start = DummyOperator(task_id="start")
    done = DummyOperator(task_id="done")

    # --- Step 1: Monitor SFTP for new files ---
    scan_ftp = FTPScannerSensor(
        task_id="scan_vendor_sftp",
        ftp_conn_id=const.VENDOR_SFTP_CONNECTION_ID,
        ftp_path="/outbound/weekly_export/",
        s3_conn_id=const.S3_CONNECTION_ID,
        s3_bucket=const.DATA_LAKE_BUCKET,
        metadata_key=f"{ROOT}/metadata/processed_files.json",
        regex_filter=r".*\.(csv|xlsx|zip)$",
        poke_interval=600,
        timeout=7200,
        mode="reschedule",
    )

    # --- Step 2: Transfer files from SFTP to S3 ---
    transfer = FTPToS3Operator(
        task_id="transfer_to_s3",
        ftp_conn_id=const.VENDOR_SFTP_CONNECTION_ID,
        ftp_path="/outbound/weekly_export/",
        s3_conn_id=const.S3_CONNECTION_ID,
        s3_bucket=const.DATA_LAKE_BUCKET,
        s3_path=f"{ROOT}/raw/",
        ds_subpath=True,
        xcom_key="files",
    )

    # --- Step 3: Convert vendor format to standard Parquet ---
    def convert_to_parquet(**context):
        """Convert vendor CSV/Excel to Parquet for efficient querying."""
        import pandas as pd
        from airflow.hooks.S3_hook import S3Hook
        import io
        import tempfile

        s3_hook = S3Hook(const.S3_CONNECTION_ID)
        ds = context["ds"]
        prefix = f"{ROOT}/raw/{ds}/"
        keys = s3_hook.list_keys(const.DATA_LAKE_BUCKET, prefix=prefix) or []

        for key in keys:
            if not key.endswith((".csv", ".xlsx")):
                continue

            body = s3_hook.get_key(key, const.DATA_LAKE_BUCKET).get()["Body"].read()
            if key.endswith(".csv"):
                df = pd.read_csv(io.BytesIO(body))
            else:
                df = pd.read_excel(io.BytesIO(body))

            # Write Parquet to pipeline bucket
            with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp:
                df.to_parquet(tmp.name, index=False, engine="pyarrow")
                parquet_key = key.replace("/raw/", "/parquet/").rsplit(".", 1)[0] + ".parquet"
                s3_hook.load_file(tmp.name, parquet_key, const.PIPELINE_BUCKET, replace=True)

    convert = PythonOperator(
        task_id="convert_to_parquet",
        python_callable=convert_to_parquet,
        provide_context=True,
    )

    # --- Step 4: Load Parquet into Snowflake ---
    load = CreateTableFromS3SnowflakeOperator(
        task_id="load_to_snowflake",
        snowflake_conn_id=const.SNOWFLAKE_PIPELINE_CONN_ID,
        s3_conn_id=const.S3_CONNECTION_ID,
        s3_prefix=f"{ROOT}/parquet/",
        table_name="VENDOR_PANEL",
        file_pattern=".*[.]parquet",
        database=const.PIPELINE_DB,
    )

    start >> scan_ftp >> transfer >> convert >> load >> done
