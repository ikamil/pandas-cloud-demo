"""
Snowflake file format creation operator.

Creates named file format objects (CSV or Parquet) used by
COPY INTO and external stage operations.
"""
from airflow.contrib.operators.snowflake_operator import SnowflakeOperator
from airflow.utils.decorators import apply_defaults

from pipeline.delivery.utils import read_sql


class CreateFileFormatSnowflakeOperator(SnowflakeOperator):
    """Create a Snowflake file format for CSV or Parquet."""

    @apply_defaults
    def __init__(
        self,
        format_name="pipeline_csv",
        format_type="CSV",
        *args,
        **kwargs,
    ):
        super().__init__(sql=None, *args, **kwargs)
        self.format_name = format_name
        self.format_type = format_type

    def pre_execute(self, context):
        self.sql = read_sql(
            "create_file_format.sql",
            database=self.database,
            schema=self.schema,
            format_name=self.format_name,
            format_type=self.format_type,
        )
