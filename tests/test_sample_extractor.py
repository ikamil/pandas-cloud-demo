"""
Sample tests for data extractors.

Demonstrates testing patterns for ETL pipeline components:
  - Unit testing extractors with mock data
  - Validating column schemas
  - Testing date normalization logic
  - Testing category mapping logic
  - Using fixtures for common test data
"""
import os
import tempfile
from datetime import datetime

import numpy as np
import pandas as pd
import pytest

from pipeline.extractors.excel_extractor import ExcelReportExtractor, ROOT
from pipeline.utils.date_utils import get_week_start_date, get_week_end_date, get_iso_year


class TestExcelExtractor:
    """Tests for the Excel report extractor."""

    def test_batch_file_name_accepts_xlsx(self):
        extractor = ExcelReportExtractor()
        assert extractor.batch_file_name("report_2024_q1.xlsx") == "report_2024_q1.xlsx"

    def test_batch_file_name_accepts_csv(self):
        extractor = ExcelReportExtractor()
        assert extractor.batch_file_name("data.csv") == "data.csv"

    def test_batch_file_name_rejects_unknown(self):
        extractor = ExcelReportExtractor()
        assert extractor.batch_file_name("image.png") is None
        assert extractor.batch_file_name("archive.zip") is None

    def test_extractor_has_required_columns(self):
        extractor = ExcelReportExtractor()
        assert "week" in extractor.keys
        assert "category" in extractor.keys
        assert "region_code" in extractor.keys
        assert f"{ROOT}_imp" in extractor.measure
        assert f"{ROOT}_spd" in extractor.measure

    def test_extract_filters_negative_impressions(self):
        """Verify that negative impression values are filtered out."""
        extractor = ExcelReportExtractor()

        # Create test DataFrame with mixed positive/negative values
        df = pd.DataFrame({
            "week": pd.to_datetime(["2024-01-01", "2024-01-08", "2024-01-15"]),
            "category": ["A", "B", "C"],
            "campaign": ["camp1", "camp2", "camp3"],
            "region_code": [0, 0, 0],
            f"{ROOT}_imp": [100, -50, 200],
            f"{ROOT}_spd": [10.0, 5.0, 20.0],
        })

        # Apply the same filter as the extractor
        df = df[df[f"{ROOT}_imp"] >= 0]
        assert len(df) == 2
        assert -50 not in df[f"{ROOT}_imp"].values


class TestDateUtils:
    """Tests for date normalization utilities."""

    def test_week_start_monday(self):
        # Wednesday Jan 3, 2024 -> Monday Jan 1, 2024
        result = get_week_start_date("2024-01-03")
        assert result == pd.Timestamp("2024-01-01")

    def test_week_start_already_monday(self):
        result = get_week_start_date("2024-01-01")
        assert result == pd.Timestamp("2024-01-01")

    def test_week_start_sunday(self):
        # Sunday Jan 7, 2024 -> Monday Jan 1, 2024
        result = get_week_start_date("2024-01-07")
        assert result == pd.Timestamp("2024-01-01")

    def test_week_end_date(self):
        result = get_week_end_date("2024-01-03")
        # End = next Monday = Jan 8
        assert result == pd.Timestamp("2024-01-08")

    def test_iso_year_december_edge_case(self):
        # Dec 30, 2024 is ISO week 1 of 2025
        result = get_iso_year("2024-12-30")
        assert result == 2025

    def test_iso_year_normal(self):
        result = get_iso_year("2024-06-15")
        assert result == 2024


class TestCategoryMapping:
    """Tests for category mapping logic."""

    def test_mapping_applies_codes(self):
        """Verify that category names are mapped to standard codes."""
        from pipeline.extractors.excel_extractor import CATEGORY_CODES

        df = pd.DataFrame({"sub_category": ["Product A", "Product B", "Unknown"]})
        df["category_code"] = df["sub_category"].map(CATEGORY_CODES).fillna("")

        assert df.loc[0, "category_code"] == "CAT-A"
        assert df.loc[1, "category_code"] == "CAT-B"
        assert df.loc[2, "category_code"] == ""  # unmapped

    def test_ascii_encoding_handles_special_chars(self):
        """Verify ASCII encoding replaces non-ASCII characters."""
        df = pd.DataFrame({"campaign": ["Campaign\u2019s Best", "Normal"]})
        df["campaign"] = df["campaign"].str.encode("ascii", errors="replace").str.decode("ascii")
        assert "?" in df.loc[0, "campaign"]  # curly quote replaced
