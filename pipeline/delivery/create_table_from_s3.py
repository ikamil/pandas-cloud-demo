"""
S3-to-Snowflake table creation operator.

Demonstrates the pattern of:
  1. Auto-detecting CSV column structure from a sample file
  2. Generating CREATE TABLE DDL dynamically
  3. Using COPY INTO with Snowflake stages and file formats
  4. Supporting both CSV and Parquet source formats
  5. Extracting metadata from filenames (e.g., category code from path)

This is the Load step of ETL - taking processed files from S3
and loading them into Snowflake tables.
"""
import inspect
import re
from typing import Union, Callable, Optional, List, Tuple, Dict, Any

from airflow.contrib.operators.snowflake_operator import SnowflakeOperator
from airflow.exceptions import AirflowSkipException
from airflow.utils.decorators import apply_defaults

from pipeline.delivery.create_strategy import CreateStrategy
from pipeline.delivery.utils import read_sql

DEFAULT_COLUMN_DETECT_ROWS = 50000


class CreateTableFromS3SnowflakeOperator(SnowflakeOperator):
    """Create a Snowflake table and COPY INTO from S3 staged files.

    Features:
      - Auto-detects columns from first CSV file if not specified
      - Supports both CSV and Parquet file patterns
      - Can extract metadata from filenames (e.g., partition key from path)
      - Configurable CREATE strategy (OR REPLACE / IF NOT EXISTS)
    """

    @apply_defaults
    def __init__(
        self,
        s3_conn_id: str = None,
        snowflake_stage: str = "pipeline_stage",
        snowflake_file_format: str = "pipeline_csv",
        file_pattern: str = ".*[.]csv[.]gz",
        s3_bucket: str = "analytics-pipeline",
        s3_prefix: str = None,
        table_name: Union[str, Callable[[str], str]] = None,
        create_strategy: CreateStrategy = CreateStrategy.CREATE_OR_REPLACE,
        parse_dates: Union[bool, list, dict] = ["week"],
        dtype: Optional[Dict[str, Any]] = None,
        filename_column: Optional[str] = "category_code",
        filename_transformation: Optional[Union[str, Callable[[str], str]]] = lambda path: (
            "split_part(split_part(metadata$filename, '/', "
            + str(path.count("/") + 1)
            + "), '.', 0)"
        ),
        columns: Optional[List[Tuple[str, str]]] = None,
        *args,
        **kwargs,
    ):
        super().__init__(sql=None, *args, **kwargs)
        self.filename_column = filename_column.upper() if filename_column else None
        self.s3_conn_id = s3_conn_id
        self.snowflake_stage = snowflake_stage.upper()
        self.snowflake_file_format = snowflake_file_format.upper()
        self.file_pattern = file_pattern
        self.s3_bucket = s3_bucket
        self.s3_prefix = s3_prefix
        self.table_name = table_name
        self.create_strategy = create_strategy
        self.filename_transformation = filename_transformation
        self.parse_dates = parse_dates
        self.dtype = dtype
        self.columns = columns

    def pre_execute(self, context):
        from pipeline.connectors.s3_pandas import S3Pandas
        self.s3_pandas = S3Pandas(self.s3_conn_id)
        self.s3_keys = self.s3_pandas.hook.list_keys(
            bucket_name=self.s3_bucket, prefix=self.s3_prefix
        )

    @property
    def s3_key(self):
        if not self.s3_keys:
            return None
        pattern = re.compile(self.file_pattern)
        keys = [it for it in self.s3_keys if re.match(pattern, it)]
        return next(iter(keys), None)

    def get_table_name(self) -> str:
        if inspect.isfunction(self.table_name):
            return self.table_name(self.s3_key).upper()
        return self.table_name.upper()

    def execute(self, context):
        self.log.info(f"Files to upload: {self.s3_keys}")
        if self.s3_key is None:
            raise AirflowSkipException("No files to upload. Skipping")

        if self.columns is None:
            self.log.info("Auto-detecting columns from first file")
            self.columns = self._detect_file_structure()

        self.log.info(
            f"Creating table {self.get_table_name()} "
            f"from s3://{self.s3_bucket}/{self.s3_prefix}"
        )

        select_columns = (
            self._get_parquet_select_columns()
            if "parquet" in self.file_pattern
            else self._get_csv_select_columns()
        )

        self.sql = read_sql(
            "create_table_from_s3.sql",
            database=self.database,
            schema=self.schema,
            table_name=self.get_table_name(),
            or_replace="OR REPLACE" if self.create_strategy.or_replace else "",
            if_not_exists="IF NOT EXISTS" if self.create_strategy.if_not_exists else "",
            select_columns=select_columns,
            stage=self.snowflake_stage,
            s3_prefix=self.s3_prefix,
            file_format=self.snowflake_file_format,
            file_pattern=self.file_pattern,
        )
        super().execute(context)

    def _detect_file_structure(self) -> List[Tuple[str, str]]:
        """Read first N rows of a CSV to detect column names and types."""
        import pandas as pd
        df = self.s3_pandas.read_csv(
            self.s3_bucket, self.s3_key,
            nrows=DEFAULT_COLUMN_DETECT_ROWS,
            parse_dates=self.parse_dates,
            dtype=self.dtype,
        )
        type_map = {"int64": "NUMBER", "float64": "FLOAT", "datetime64[ns]": "DATE"}
        return [
            (col, type_map.get(str(df[col].dtype), "VARCHAR"))
            for col in df.columns
        ]

    def _get_csv_select_columns(self) -> str:
        """Generate SELECT column list for CSV COPY INTO."""
        lines = []
        for i, (col, dtype) in enumerate(self.columns, start=1):
            cast = f"${i}::{dtype}" if dtype != "VARCHAR" else f"${i}"
            lines.append(f"  {cast} AS {col.upper()}")
        if self.filename_column:
            lines.append(f"  {self.filename_transformation} AS {self.filename_column}")
        return ",\n".join(lines)

    def _get_parquet_select_columns(self) -> str:
        """Generate SELECT column list for Parquet COPY INTO."""
        lines = [f"  $1:{col}::{dtype} AS {col.upper()}" for col, dtype in self.columns]
        return ",\n".join(lines)
