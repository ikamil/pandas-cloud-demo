"""
Category mapping operator.

Demonstrates the data enrichment / standardization pattern:
  1. Read extracted CSV files from S3
  2. Map raw category names to standard codes using a dictionary
  3. Handle unmapped categories (log warnings, save mapping errors)
  4. Optionally remap campaigns to different category codes
  5. Handle geographic code remapping
  6. Split output by category code into separate files

This is the core data harmonization step - turning vendor-specific
naming into a unified taxonomy before loading to the warehouse.
"""
import logging
import os
import tempfile

import numpy as np
import pandas as pd
from airflow.hooks.S3_hook import S3Hook
from airflow.models.baseoperator import BaseOperator
from airflow.utils.decorators import apply_defaults


class CategoryMapOperator(BaseOperator):
    """Map raw category names to standardized codes.

    Reads gzipped CSV files from S3, applies a category mapping dictionary,
    reports unmapped categories, and writes standardized output.

    When split_categories=True, writes one file per category code
    for downstream table partitioning.
    """

    @apply_defaults
    def __init__(
        self,
        s3_conn_id,
        src_bucket_name,
        dest_bucket_name,
        src_key_prefix,
        dest_key_prefix,
        category_map: dict,
        key_columns: list,
        measure_columns: list,
        split_categories=True,
        src_header=False,
        geo_map=None,
        campaigns_map=None,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.s3_conn_id = s3_conn_id
        self.src_bucket_name = src_bucket_name
        self.dest_bucket_name = dest_bucket_name
        self.src_key_prefix = src_key_prefix
        self.dest_key_prefix = dest_key_prefix
        self.category_map = category_map
        self.key_columns = key_columns
        self.measure_columns = measure_columns
        self.split_categories = split_categories
        self.src_header = src_header
        self.geo_map = geo_map
        self.campaigns_map = campaigns_map

    def execute(self, context):
        s3_hook = S3Hook(self.s3_conn_id)
        dest_bucket = s3_hook.get_bucket(self.dest_bucket_name)
        src_bucket = s3_hook.get_bucket(self.src_bucket_name)

        # Clear destination
        dest_bucket.objects.filter(Prefix=self.dest_key_prefix).delete()

        agg_dict = dict.fromkeys(self.measure_columns, "sum")
        agg_dict["week"] = "min"

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_file = os.path.join(tmp_dir, "tmp.csv.gz")
            keys = {
                f.key
                for f in src_bucket.objects.filter(Prefix=self.src_key_prefix)
                if f.key.endswith(".csv.gz")
            }
            if not keys:
                return

            df_list, df_missing_list = [], []

            for key in keys:
                logging.info(f"Reading {key}")
                with open(tmp_file, "wb") as data:
                    src_bucket.download_fileobj(key, data)

                if self.src_header:
                    df = pd.read_csv(
                        tmp_file,
                        dtype={c: np.str_ for c in self.key_columns},
                        compression="gzip",
                    )
                else:
                    df = pd.read_csv(
                        tmp_file,
                        header=None,
                        names=self.key_columns + self.measure_columns,
                        dtype={c: np.str_ for c in self.key_columns},
                        compression="gzip",
                    )

                if len(df) == 0:
                    continue

                # Ensure standard columns
                if "sub_category" not in self.key_columns:
                    df["sub_category"] = df["category"]
                for c in ["category", "sub_category", "campaign"]:
                    df[c] = df[c].fillna("")
                for c in ["campaign", "sub_category"]:
                    df[c] = df[c].str.encode("ascii", errors="replace").str.decode("ascii")
                df = df[df["sub_category"] != ""]

                # Report unmapped categories
                unmapped = df[~df["sub_category"].isin(self.category_map.keys())]
                if len(unmapped) > 0:
                    df_missing_list.append(
                        unmapped.groupby(["category", "sub_category", "campaign"], as_index=False)
                        .agg(agg_dict)
                    )

                # Apply mapping
                df["category_code"] = df["sub_category"].map(self.category_map).fillna("")
                for c in ["category", "sub_category", "campaign", "category_code"]:
                    df[c] = df[c].fillna("")

                # Optional campaign-level remapping
                if self.campaigns_map is not None:
                    df_camp_map = pd.DataFrame.from_records(
                        self.campaigns_map,
                        columns=["sub_category", "campaign", "_new_code"],
                    )
                    df = df.merge(df_camp_map, on=["sub_category", "campaign"], how="left")
                    df.loc[df["_new_code"].notnull(), "category_code"] = df["_new_code"]
                    df.drop(columns=["_new_code"], inplace=True)

                # Split and write by category code
                if self.split_categories:
                    df2 = df[df["category_code"] != ""]
                    df2 = df2.groupby(["category_code", "week", "region_code"], as_index=False).sum()
                    df_list.append(df2[["category_code", "week", "region_code"] + self.measure_columns])
                else:
                    df.to_csv(tmp_file, compression="gzip", header=True, index=False)
                    dest_bucket.upload_file(tmp_file, os.path.join(self.dest_key_prefix, os.path.basename(key)))

            # Write unmapped categories report
            if df_missing_list:
                logging.warning("Unmapped categories found!")
                df = pd.concat(df_missing_list, ignore_index=True, copy=False)
                df.to_csv(tmp_file, header=True, index=True, compression=None)
                dest_bucket.upload_file(tmp_file, self.dest_key_prefix + "_mapping_errors.csv")

            # Write per-category-code files
            if df_list:
                df_res = pd.concat(df_list, ignore_index=True, copy=False)
                for code in df_res["category_code"].unique():
                    logging.info(f"Writing {code}")
                    df = df_res[df_res["category_code"] == code].drop(columns=["category_code"])
                    df = df.groupby(["week", "region_code"]).sum()[self.measure_columns]
                    df.to_csv(tmp_file, compression="gzip", header=True, index=True)
                    dest_bucket.upload_file(tmp_file, self.dest_key_prefix + code + ".csv.gz")

            os.remove(tmp_file)
