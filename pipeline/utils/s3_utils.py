"""
S3 utility functions for pipeline I/O.

Provides common patterns for reading/writing DataFrames to S3,
listing keys, and managing pipeline file organization.
"""
import io
import os
import tempfile
from typing import List
from urllib import parse

import pandas as pd
from airflow.hooks.S3_hook import S3Hook
from pandas import DataFrame

from dags import constants


def write_df_to_csv_s3(data_frame: DataFrame, key: str, bucket_name: str, s3_hook: S3Hook):
    """Write a DataFrame to S3 as CSV via in-memory buffer."""
    buffer = io.StringIO()
    data_frame.to_csv(buffer, index=False)
    s3_hook.load_string(buffer.getvalue(), key, bucket_name)


def write_df_to_s3_compressed(
    data_frame: DataFrame,
    key: str,
    bucket_name: str,
    s3_hook: S3Hook,
    header: bool = True,
    replace: bool = False,
):
    """Write a DataFrame to S3 as gzip CSV via temp file.

    Supports .csv.gz extension for automatic pandas compression.
    """
    with tempfile.TemporaryDirectory() as tmp_dir:
        filename = os.path.basename(key)
        tmp_file = os.path.join(tmp_dir, filename)
        data_frame.to_csv(tmp_file, index=False, header=header)
        s3_hook.load_file(filename=tmp_file, key=key, bucket_name=bucket_name, replace=replace)


def get_source_keys(
    src_prefix: str,
    s3_hook: S3Hook,
    keys_ending: str = "",
    bucket: str = constants.DATA_LAKE_BUCKET,
) -> List[str]:
    """List S3 keys under a prefix, optionally filtering by suffix."""
    keys = s3_hook.list_keys(prefix=src_prefix, bucket_name=bucket)
    if keys_ending:
        keys = [k for k in keys if k.endswith(keys_ending)]
    if not keys:
        raise Exception(f"No keys found under {src_prefix}")
    return keys


def expand_prefix_with_dag_run(prefix: str, context, flavor: str = "") -> str:
    """Create a unique S3 prefix per DAG run for data isolation.

    Prevents data from different runs from mixing by appending
    the run_id to the prefix.
    """
    if not prefix.endswith("/"):
        prefix += "/"
    return f"{prefix}{parse.quote(context['run_id'])}_{flavor}/"
