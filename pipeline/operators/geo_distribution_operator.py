"""
Geographic distribution operator.

Demonstrates distributing national-level metrics into regional breakdowns
using population/market-share weights.

When source data is reported at national level (region_code=0),
this operator distributes the values across all regions proportionally
based on a weight table (e.g., population shares, market penetration).

Pattern: National data -> weighted regional distribution -> regional-level output
"""
import logging
import os
import tempfile

import numpy as np
import pandas as pd
from airflow.hooks.S3_hook import S3Hook
from airflow.models.baseoperator import BaseOperator
from airflow.utils.decorators import apply_defaults

REGION_CODE = "region_code"
WEIGHT = "weight"
NORMALIZED_WEIGHT = "normalized_weight"


class NationalToRegionalOperator(BaseOperator):
    """Distribute national-level metrics to regional level using weights.

    Reads data from S3, identifies national records (region_code=0),
    distributes their measures across all regions using a weight table,
    then combines with any already-regional data.
    """

    @apply_defaults
    def __init__(
        self,
        s3_conn_id,
        src_bucket_name,
        dest_bucket_name,
        src_key_prefix,
        dest_key_prefix,
        key_columns,
        measure_columns,
        round_decimals=6,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.s3_conn_id = s3_conn_id
        self.src_bucket_name = src_bucket_name
        self.dest_bucket_name = dest_bucket_name
        self.src_key_prefix = src_key_prefix
        self.dest_key_prefix = dest_key_prefix
        self.key_columns = key_columns
        self.measure_columns = measure_columns
        self.round_decimals = round_decimals

    def execute(self, context):
        s3_hook = S3Hook(self.s3_conn_id)
        src_bucket = s3_hook.get_bucket(self.src_bucket_name)
        dest_bucket = s3_hook.get_bucket(self.dest_bucket_name)

        # Load regional weight table (e.g., population proportions)
        weights_key = "reference/regional_weights.csv"
        weights_df = pd.read_csv(
            f"s3://{self.src_bucket_name}/{weights_key}",
            dtype={REGION_CODE: int},
        )

        # Normalize weights to sum to 1.0
        weights_df[NORMALIZED_WEIGHT] = weights_df[WEIGHT] / weights_df[WEIGHT].sum()

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_file = os.path.join(tmp_dir, "tmp.csv.gz")
            keys = {
                f.key
                for f in src_bucket.objects.filter(Prefix=self.src_key_prefix)
                if f.key.endswith(".csv.gz")
            }

            for key in keys:
                with open(tmp_file, "wb") as data:
                    src_bucket.download_fileobj(key, data)

                df = pd.read_csv(tmp_file, compression="gzip", header=0)

                # Separate national (region_code=0) and regional records
                national = df[df[REGION_CODE] == 0].drop(columns=[REGION_CODE])
                regional = df[df[REGION_CODE] != 0]

                if len(national) > 0:
                    # Cross-join national data with weight table
                    national["_join"] = 1
                    weights_df["_join"] = 1
                    distributed = national.merge(weights_df, on="_join").drop(columns=["_join"])

                    # Apply weights to all measure columns
                    for col in self.measure_columns:
                        distributed[col] = (
                            distributed[col] * distributed[NORMALIZED_WEIGHT]
                        ).round(self.round_decimals)

                    distributed = distributed.drop(columns=[WEIGHT, NORMALIZED_WEIGHT])

                    # Combine with existing regional data
                    df = pd.concat([regional, distributed], ignore_index=True)
                    df = df.groupby(self.key_columns, as_index=False).agg(
                        {c: "sum" for c in self.measure_columns}
                    )
                else:
                    df = regional

                dest_key = os.path.join(self.dest_key_prefix, os.path.basename(key))
                df.to_csv(tmp_file, compression="gzip", header=True, index=False)
                dest_bucket.upload_file(tmp_file, dest_key)
                logging.info(f"Distributed {key} -> {dest_key}: {len(df)} rows")
