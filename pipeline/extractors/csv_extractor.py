"""
CSV-based data extractor with S3 Select server-side filtering.

Demonstrates:
  - S3 Select for server-side row filtering before download
  - Chunked CSV reading for memory efficiency on large files
  - Date-to-week normalization using integer arithmetic
  - Sub-category hierarchy handling
  - Multi-measure aggregation (impressions + spend for total and video)

Pattern used for: social media platform exports, ad platform bulk reports,
any large CSV datasets delivered to S3.
"""
import logging
import os

import numpy as np
import pandas as pd
from pandas import DataFrame

from pipeline.extractors.base_extractor import BaseDataExtractor

PLATFORM_MEASURES = ["platform_total_imp", "platform_video_imp", "platform_total_spd", "platform_video_spd"]
PLATFORM_KEYS = ["region_code", "week", "category", "sub_category", "campaign"]


class CSVPlatformExtractor(BaseDataExtractor):
    """Extracts ad platform data from CSV files using S3 Select.

    Features:
      - Server-side SQL filtering via S3 Select (reduces data transfer)
      - Chunked reading for multi-GB files (1M rows per chunk)
      - Week normalization via epoch-based integer division
      - Sub-category hierarchy (category/sub_category concatenation)
      - Fills missing measure columns with zeros
    """

    def __init__(self, metric_type: str):
        """
        Args:
            metric_type: 'imp' for impressions or 'spd' for spend data
        """
        self.metric_type = metric_type

    def batch_file_name(self, src_key):
        if (not src_key.endswith(f"_dma_{self.metric_type}.csv")) or (len(src_key.split("/")) != 3):
            return None
        (quarter, file_type) = src_key.replace(" ", "").split("/")[0:2]
        if quarter < "2016-Q2":
            return None
        return f"{file_type}_{quarter}_{self.metric_type}"

    def s3_select_expression(self):
        """Server-side SQL to pre-filter rows and select only needed columns."""
        postfix = "imp" if self.metric_type == "imp" else "usd_spd"
        return f"""\
            SELECT region_code, report_date, parent_name,
                 category_name, campaign_name, total_{postfix}, total_video_{postfix}
            FROM s3object
            WHERE account_id <> '''000000000' """

    def extract_df(self, tmp_file, src_key, data_vault=False):
        return self._process_csv(tmp_file)

    def _process_csv(self, tmp_file: str) -> pd.DataFrame:
        """Read CSV in chunks, normalize weeks, aggregate measures."""
        chunks = pd.read_csv(
            tmp_file,
            names=[
                "region_code", "report_dt", "category", "sub_category",
                "campaign", f"platform_total_{self.metric_type}",
                f"platform_video_{self.metric_type}",
            ],
            dtype={c: np.str_ for c in ["region_code", "report_dt", "category", "sub_category", "campaign"]},
            chunksize=1024 * 1024,
        )

        df_list = []
        for df in chunks:
            # Filter valid region codes
            df = df[(df["region_code"] >= "000") & (df["region_code"] <= "999")]
            df["region_code"] = df["region_code"].astype(np.int32)

            # Normalize dates to week-start using epoch-based integer division
            df["week"] = (
                df["report_dt"].astype(np.datetime64) - np.datetime64("2007-01-01")
            ).dt.days.floordiv(7)
            df["week"] = (
                np.datetime64("2007-01-01") + pd.to_timedelta(df["week"] * 7, unit="D")
            ).astype(np.str_)

            # Build sub-category hierarchy
            df.loc[
                df["sub_category"].str.lower() != df["category"].str.lower(),
                "sub_category",
            ] = df["category"] + "/" + df["sub_category"]

            # Aggregate within chunk
            df = df.groupby(PLATFORM_KEYS).sum()

            # Ensure all measure columns exist
            for m in set(PLATFORM_MEASURES) - set(df.columns):
                df[m] = 0

            df = df.reset_index()[PLATFORM_KEYS + PLATFORM_MEASURES]
            df_list.append(df)

        # Final cross-chunk aggregation
        df = pd.concat(df_list, ignore_index=True, copy=False)
        df = df.groupby(PLATFORM_KEYS).sum()
        df = df.reset_index()[PLATFORM_KEYS + PLATFORM_MEASURES]
        return df


class CSVPlatformExtractorV2(BaseDataExtractor):
    """V2 extractor with simplified column schema and video flag."""

    def batch_file_name(self, src_key):
        if not src_key.endswith(".csv") or len(src_key.split("/")) < 2:
            return None
        return "v2_" + os.path.splitext(src_key)[0].replace("/", "_")

    def s3_select_expression(self):
        return '''\
            SELECT "Region Code", "Date", "Category Name", "Campaign Name", "Video", "Impressions", "Spend"
            FROM s3object
        '''

    def extract_df(self, tmp_file, src_key, data_vault=False):
        df = pd.read_csv(
            tmp_file,
            names=["region_code", "report_dt", "category", "campaign", "video", "impressions", "spend"],
            dtype={c: np.str_ for c in ["region_code", "report_dt", "category", "campaign", "video"]},
        )
        df["region_code"] = pd.to_numeric(df["region_code"], errors="coerce").fillna(0).astype(int)
        df["week"] = pd.to_datetime(df["report_dt"]).dt.to_period("W-SUN").dt.start_time.dt.strftime("%Y-%m-%d")

        # Split impressions/spend by video flag
        df["platform_total_imp"] = df["impressions"]
        df["platform_video_imp"] = np.where(df["video"] == "true", df["impressions"], 0)
        df["platform_total_spd"] = df["spend"]
        df["platform_video_spd"] = np.where(df["video"] == "true", df["spend"], 0)

        return df.groupby(PLATFORM_KEYS, as_index=False)[PLATFORM_MEASURES].sum()
