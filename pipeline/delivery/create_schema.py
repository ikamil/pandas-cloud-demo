"""
Snowflake schema creation operator.

Creates a schema in Snowflake using configurable strategy
(CREATE OR REPLACE vs CREATE IF NOT EXISTS).
Reads SQL from a template file and injects runtime parameters.
"""
from airflow.contrib.operators.snowflake_operator import SnowflakeOperator
from airflow.utils.decorators import apply_defaults

from pipeline.delivery.create_strategy import CreateStrategy
from pipeline.delivery.utils import read_sql


class CreateSchemaSnowflakeOperator(SnowflakeOperator):
    """Create a Snowflake schema using templated SQL."""

    @apply_defaults
    def __init__(
        self,
        create_strategy: CreateStrategy = CreateStrategy.CREATE_OR_REPLACE,
        *args,
        **kwargs,
    ):
        super().__init__(sql=None, *args, **kwargs)
        self.create_strategy = create_strategy

    def pre_execute(self, context):
        self.sql = read_sql(
            "create_schema.sql",
            database=self.database,
            schema=self.schema,
            or_replace="OR REPLACE" if self.create_strategy.or_replace else "",
            if_not_exists="IF NOT EXISTS" if self.create_strategy.if_not_exists else "",
        )
