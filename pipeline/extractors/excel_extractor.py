"""
Excel-based data extractor.

Demonstrates extracting metrics from Excel workbooks where:
  - Files may have header rows to skip
  - Column names differ from standard schema
  - Data needs category-level re-classification
  - Negative values are filtered out
  - Dates are normalized to week-start boundaries

Pattern used for: aggregated media reports, partner spend summaries,
campaign performance exports delivered as .xlsx files.
"""
import logging
import os
from typing import Optional

import numpy as np
import pandas as pd
from pandas import DataFrame

from pipeline.extractors.base_extractor import BaseDataExtractor
from pipeline.utils.date_utils import get_week_start_date

ROOT = 'media_report'

# Categories that should fall back to parent-level classification
FALLBACK_CATEGORIES = ["Not Classified", "N/A"]

# Sample category-to-code mapping (sanitized)
CATEGORY_CODES = {
    "Product A": "CAT-A",
    "Product B": "CAT-B",
    "Product C": "CAT-C",
    "Product D": "CAT-D1",
    "Product D Variant": "CAT-D2",
    "Product E": "CAT-E",
    "Not Classified": "",
}


class ExcelReportExtractor(BaseDataExtractor):
    """Extracts metrics from multi-sheet Excel workbooks.

    Handles:
      - Skipping header rows (e.g. 6-row report metadata)
      - Column renaming to standard schema
      - Fallback category logic
      - Negative-value filtering
      - Week normalization and aggregation
    """
    measure = [f"{ROOT}_imp", f"{ROOT}_spd"]
    keys = ["week", "category", "campaign", "region_code"]
    required_cols = keys + measure

    cols_mapping = {
        "p_Sub Category": "category",
        "Week": "week",
        "p_Campaign Name": "campaign",
        "p_Impressions": f"{ROOT}_imp",
        "p_Actualized Cost": f"{ROOT}_spd",
    }

    def batch_file_name(self, src_key):
        file_name = os.path.basename(src_key)
        (_, ext) = os.path.splitext(file_name)
        if ext.lower() in [".xls", ".xlsx", ".csv"]:
            return file_name
        return None

    def extract_df(self, tmp_file, src_key: str, data_vault: bool = False):
        self.data_vault = data_vault
        df = self._extract_from_excel(tmp_file, src_key)
        if df is None:
            return None

        # Default region code to 0 (national-level)
        df["region_code"] = 0

        # Re-classify fallback categories to parent level
        df["category"] = np.where(
            df["category"].isin(FALLBACK_CATEGORIES),
            df["p_Parent Category"],
            df["category"],
        )

        df = df[self.required_cols]

        # Filter out negative impressions (data quality rule)
        df = df[df[f"{ROOT}_imp"] >= 0]

        if not self.data_vault:
            df["week"] = df["week"].apply(get_week_start_date)
            df = df.groupby(self.keys, as_index=False).agg(
                {c: "sum" for c in self.measure}
            )

        df["week"] = df["week"].dt.strftime("%Y-%m-%d")
        return df

    def _extract_from_excel(self, tmp_file, src_key) -> Optional[DataFrame]:
        """Parse all sheets from an Excel workbook, skipping 6 header rows."""
        xf = pd.ExcelFile(tmp_file)
        df_list = []

        for i, sheet_name in enumerate(xf.sheet_names):
            logging.info(f"{ROOT} Opening sheet {sheet_name}.")
            df = xf.parse(i, skiprows=6)

            if len(df) == 0:
                logging.info(f"{ROOT} Sheet {src_key}/{sheet_name} has no data. Skipped.")
                continue

            df.rename(inplace=True, columns=self.cols_mapping)
            df_list.append(df)

        if len(df_list) == 1:
            return df_list[0]
        elif len(df_list) > 1:
            return pd.concat(df_list, ignore_index=True, copy=False)
        else:
            logging.warning(f"{ROOT} [{src_key}]: No valid data tables found")
            return None
