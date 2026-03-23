"""
Core data extraction operator for Airflow.

Orchestrates the full Extract phase of ETL:
  1. Lists source files in S3
  2. Skips already-processed files (incremental mode)
  3. Downloads each file (or uses S3 Select for server-side filtering)
  4. Calls the extractor to parse into DataFrame
  5. Applies date range filtering
  6. Uploads result as compressed CSV to pipeline bucket
  7. Moves source files to processed/error folders

Supports:
  - Multiple source configs (different prefixes with date ranges)
  - S3 Select SQL for server-side pre-filtering
  - Gzip compression for output
  - Error handling with file relocation
"""
import gzip
import json
import logging
import os
import tempfile
from datetime import datetime, date
from typing import List

import pandas as pd
from airflow.hooks.S3_hook import S3Hook
from airflow.models.baseoperator import BaseOperator
from airflow.utils.decorators import apply_defaults

from pipeline.extractors.base_extractor import BaseDataExtractor

try:
    import importlib.resources as pkg_resources
except ImportError:
    import importlib_resources as pkg_resources


class DataConfig:
    """Configuration for a data source partition (prefix + date range)."""

    def __init__(self, src_key_prefix, file_prefix, from_dt, to_dt):
        self.src_key_prefix = src_key_prefix
        self.file_prefix = file_prefix
        self.from_dt = from_dt
        self.to_dt = to_dt


def load_data_config(src_bucket, src_key_prefix, src_config) -> List[DataConfig]:
    """Load data source configuration from JSON or create default."""
    if src_config is not None:
        with open(src_config) as fp:
            return json.load(
                fp,
                object_hook=lambda cfg: DataConfig(
                    src_key_prefix=cfg["src_key_prefix"],
                    file_prefix=cfg["file_prefix"],
                    from_dt=date(*map(int, cfg["from_dt"].split("-"))),
                    to_dt=date(*map(int, cfg["to_dt"].split("-"))),
                ),
            )
    return [
        DataConfig(
            src_key_prefix=src_key_prefix,
            file_prefix="",
            from_dt=date.min,
            to_dt=date.max,
        )
    ]


class DataExtractOperator(BaseOperator):
    """Download source files from S3, extract via extractor, upload results.

    Supports incremental processing: already-processed files are skipped.
    Uses S3 Select when extractor provides a SQL expression.
    """

    @apply_defaults
    def __init__(
        self,
        s3_conn_id,
        src_bucket_name,
        dest_bucket_name,
        dest_key_prefix,
        extractor: BaseDataExtractor,
        src_key_prefix=None,
        src_config=None,
        drop_existing=False,
        data_vault=False,
        processed_folder=None,
        error_folder=None,
        to_compress=True,
        header=False,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.s3_conn_id = s3_conn_id
        self.src_bucket_name = src_bucket_name
        self.dest_bucket_name = dest_bucket_name
        if (src_config is None) == (src_key_prefix is None):
            raise ValueError("Exactly one of src_key_prefix or src_config must be set")
        self.src_key_prefix = src_key_prefix
        self.src_config = src_config
        self.dest_key_prefix = dest_key_prefix
        self.extractor = extractor
        self.drop_existing = drop_existing
        self.data_vault = data_vault
        self.processed_folder = processed_folder
        self.error_folder = error_folder
        self.to_compress = to_compress
        self.header = header

    def execute(self, context):
        s3_hook = S3Hook(self.s3_conn_id)
        dest_bucket = s3_hook.get_bucket(self.dest_bucket_name)
        src_bucket = s3_hook.get_bucket(self.src_bucket_name)

        # Determine already-processed files (incremental mode)
        if self.drop_existing:
            dest_bucket.objects.filter(Prefix=self.dest_key_prefix).delete()
            existing_files = set()
        else:
            existing_files = {
                f.key.replace(self.dest_key_prefix, "")
                for f in dest_bucket.objects.filter(Prefix=self.dest_key_prefix)
                if f.key.replace(self.dest_key_prefix, "")
            }

        with tempfile.TemporaryDirectory() as tmp_dir:
            for config in load_data_config(src_bucket, self.src_key_prefix, self.src_config):
                logging.info(f"Using source: {config.src_key_prefix}")
                src_files = {
                    f.key.replace(config.src_key_prefix, "")
                    for f in src_bucket.objects.filter(Prefix=config.src_key_prefix)
                    if f.key.replace(config.src_key_prefix, "")
                }

                for s in src_files:
                    fname = self.extractor.batch_file_name(s)
                    if fname is None:
                        continue
                    fname = config.file_prefix + fname
                    if not fname.endswith(".csv.gz"):
                        fname += ".csv.gz"
                    if fname in existing_files:
                        continue

                    logging.info(f"{datetime.now()} {s}")

                    # Download or S3 Select
                    sql_stmt = self.extractor.s3_select_expression()
                    if sql_stmt is None:
                        ext = os.path.splitext(s)[1]
                        tmp_file = os.path.join(tmp_dir, "tmp" + ext)
                        with open(tmp_file, "wb") as data:
                            src_bucket.download_fileobj(config.src_key_prefix + s, data)
                    else:
                        tmp_file = os.path.join(tmp_dir, "tmp.csv.gz")
                        response = s3_hook.get_conn().select_object_content(
                            Bucket=self.src_bucket_name,
                            Key=config.src_key_prefix + s,
                            Expression=sql_stmt,
                            ExpressionType="SQL",
                            InputSerialization={"CSV": {"FileHeaderInfo": "Use"}},
                            OutputSerialization={"CSV": {}},
                        )
                        with gzip.open(tmp_file, "wb") as data:
                            for event in response["Payload"]:
                                if "Records" in event:
                                    data.write(event["Records"]["Payload"])

                    # Extract
                    df = self.extractor.extract_df(tmp_file, s, self.data_vault)

                    if df is None:
                        logging.error(f"Could not extract data from {s}")
                        if self.error_folder:
                            self._move_file(s3_hook, config.src_key_prefix + s, self.error_folder)
                    else:
                        logging.info(f"Extracted {len(df)} rows from {s}")
                        if not self.data_vault:
                            df = df[
                                (df["week"] <= config.to_dt.isoformat())
                                & (df["week"] >= config.from_dt.isoformat())
                            ]

                        compression = "gzip" if self.to_compress else "infer"
                        if not self.to_compress:
                            fname = fname.replace(".gz", "")

                        df.to_csv(tmp_file, index=False, header=self.header, compression=compression)
                        dest_bucket.upload_file(tmp_file, self.dest_key_prefix + fname)

                        if self.processed_folder:
                            self._move_file(s3_hook, config.src_key_prefix + s, self.processed_folder)

                    os.remove(tmp_file)

    @staticmethod
    def _move_file(s3_hook, src_key, dest_prefix):
        """Move a processed/failed file to a different S3 prefix."""
        filename = os.path.basename(src_key)
        s3_hook.copy_object(
            source_bucket_key=src_key,
            dest_bucket_key=dest_prefix + filename,
        )
