"""
Multi-sheet Excel extractor with regex-based sheet classification.

Demonstrates extracting data from complex Excel workbooks where:
  - Each sheet represents a different channel (Display, Search, Video)
  - Sheet names follow a naming convention parsed with regex
  - Columns vary across sheets and need normalization
  - Multiple data channels produce separate metric columns
  - Spend requires adjustment factors from companion sheets

Pattern used for: retail media platform exports, marketplace advertising
reports, multi-channel performance workbooks.
"""
import io
import logging
import re
from typing import List, Tuple

import numpy as np
import pandas as pd
from airflow.hooks.S3_hook import S3Hook
from pandas import DataFrame

from dags import constants

DATE = "date"
WEEK = "week"
REGION_CODE = "region_code"
CATEGORY = "category"
CAMPAIGN = "campaign"

SEARCH_IMP = "search_imp"
SEARCH_SPEND = "search_spd"
DISPLAY_IMP = "display_imp"
DISPLAY_SPEND = "display_spd"
VIDEO_IMP = "video_imp"
VIDEO_SPEND = "video_spd"

ALL_KEYS = [REGION_CODE, WEEK, CATEGORY, CAMPAIGN]
ALL_MEASURES = [SEARCH_IMP, SEARCH_SPEND, DISPLAY_IMP, DISPLAY_SPEND, VIDEO_IMP, VIDEO_SPEND]

# Maps common column name variants to standard names
COLUMNS_TO_RENAME = {
    "Campaign Name": CAMPAIGN,
    "Order (Campaign Name)": CAMPAIGN,
    "Row Labels": CAMPAIGN,
    "Campaign": CAMPAIGN,
    "Total cost": "total_cost",
    "Total Cost": "total_cost",
    "Cost": "total_cost",
    "Brand": CATEGORY,
    "hit_day": DATE,
}

EXCLUDE_SHEETS = ["Summary"]

# Regex to parse sheet names like "2024_CategoryA-Display Data"
SHEET_NAME_PATTERN = re.compile(
    r"^(\d{4}_)?(?P<category>.+?)[-_ ]?"
    r"(?P<self>Self)?(?P<managed>Mana?ged)?\.?"
    r"(Serv|Service)?(DSP)?[_. ]?"
    r"(Display|DSP|Search).*$"
)


def read_multi_channel_file(
    key: str,
    s3_hook: S3Hook,
    bucket: str = constants.DATA_LAKE_BUCKET,
) -> Tuple[DataFrame, List[str]]:
    """Read a multi-sheet Excel file, classify sheets by channel, merge results.

    Returns:
        Tuple of (merged DataFrame, list of warning messages)
    """
    warnings: List[str] = []
    data_frames: List[DataFrame] = []

    with pd.ExcelFile(
        io.BytesIO(s3_hook.get_key(key, bucket).get()["Body"].read())
    ) as excel_file:
        sheets_to_process = [
            name for name in excel_file.sheet_names
            if name not in EXCLUDE_SHEETS and not name.startswith("IGNORE")
        ]

        for sheet_name in sheets_to_process:
            result = _read_sheet(excel_file, sheet_name, key=key)
            data_frames.append(result[0])
            warnings += result[1]

    if data_frames:
        return pd.concat(data_frames, ignore_index=True), warnings
    return DataFrame(), warnings


def _read_sheet(
    excel_file: pd.ExcelFile,
    sheet_name: str,
    key: str,
) -> Tuple[DataFrame, List[str]]:
    """Read and classify a single sheet by its name pattern.

    The sheet name determines which channel the data belongs to
    (Search, Display, or Video) and maps metrics accordingly.
    """
    warnings = []
    match = SHEET_NAME_PATTERN.match(sheet_name)

    if not match:
        warnings.append(f"Sheet '{sheet_name}' in {key} did not match naming pattern")
        return DataFrame(), warnings

    df = excel_file.parse(sheet_name)
    df.rename(columns=COLUMNS_TO_RENAME, inplace=True)

    category = match.group("category").strip()
    df[CATEGORY] = category
    df[REGION_CODE] = 0

    # Determine channel from sheet name
    sheet_lower = sheet_name.lower()
    if "search" in sheet_lower:
        df[SEARCH_IMP] = pd.to_numeric(df.get("Impressions", 0), errors="coerce").fillna(0)
        df[SEARCH_SPEND] = pd.to_numeric(df.get("total_cost", 0), errors="coerce").fillna(0)
        df[DISPLAY_IMP] = 0
        df[DISPLAY_SPEND] = 0
    elif "display" in sheet_lower or "dsp" in sheet_lower:
        df[DISPLAY_IMP] = pd.to_numeric(df.get("Impressions", 0), errors="coerce").fillna(0)
        df[DISPLAY_SPEND] = pd.to_numeric(df.get("total_cost", 0), errors="coerce").fillna(0)
        df[SEARCH_IMP] = 0
        df[SEARCH_SPEND] = 0
    else:
        warnings.append(f"Unknown channel in sheet '{sheet_name}'")

    df[VIDEO_IMP] = 0
    df[VIDEO_SPEND] = 0

    # Normalize date to week
    if DATE in df.columns:
        df[WEEK] = pd.to_datetime(df[DATE]).dt.to_period("W-SUN").dt.start_time.dt.strftime("%Y-%m-%d")

    if CAMPAIGN not in df.columns:
        df[CAMPAIGN] = ""

    return df[ALL_KEYS + ALL_MEASURES], warnings
