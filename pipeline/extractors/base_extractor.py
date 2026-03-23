"""
Base extractor class for all data source extractors.

Every data source (Excel, CSV, API) implements this interface.
The DataExtractOperator calls these methods during the Extract phase:
  1. batch_file_name()  - decide if a source file should be processed
  2. s3_select_expression() - optional server-side SQL filtering on S3
  3. extract_df()       - parse file into a pandas DataFrame
"""
import os
from typing import Optional

import pandas as pd
from pandas import DataFrame


class BaseDataExtractor:
    """Abstract base for all data extractors.

    Subclasses define:
      - keys: grouping columns (e.g. week, region_code, category)
      - measure: numeric columns (e.g. impressions, spend)
      - cols_mapping: maps raw column names to standard names
    """

    keys = []
    measure = []
    cols_mapping = {}

    def batch_file_name(self, src_key: str) -> Optional[str]:
        """Return destination filename for a source key, or None to skip."""
        return None

    def s3_select_expression(self) -> Optional[str]:
        """Return an S3 Select SQL expression for server-side filtering, or None."""
        return None

    def extract_df(self, tmp_file: str, src_key: str, data_vault: bool = False) -> Optional[DataFrame]:
        """Parse a local temp file into a DataFrame with standard columns."""
        return None
