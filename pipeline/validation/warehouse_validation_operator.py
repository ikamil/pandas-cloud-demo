"""
Snowflake warehouse data validation operator.

Validates data after it has been loaded into Snowflake tables,
ensuring row counts, value ranges, and referential integrity
match expectations defined in Great Expectations suites.

This is the post-load validation step:
  Extract -> Transform -> Load -> Validate (this)
"""
import logging

from airflow import AirflowException
from airflow.models.baseoperator import BaseOperator
from airflow.utils.decorators import apply_defaults
from great_expectations import DataContext


class WarehouseValidationOperator(BaseOperator):
    """Validate Snowflake table data using Great Expectations.

    Connects to Snowflake via a GE datasource and runs expectation
    suites against the loaded data. Supports:
      - Table-level expectations (row count, schema)
      - Column-level expectations (nulls, ranges, sets)
      - Cross-table referential checks
    """

    @apply_defaults
    def __init__(
        self,
        sf_conn_id: str,
        validation_config: str,
        database: str = None,
        schema: str = None,
        hard_fail: bool = True,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.sf_conn_id = sf_conn_id
        self.validation_config_name = validation_config
        self.database = database
        self.schema = schema
        self.hard_fail = hard_fail

    def execute(self, context):
        ge_context = DataContext()

        # Load config
        import json
        import os
        config_path = os.path.join(
            os.path.dirname(__file__), "..", "..", "great_expectations", "configs",
            self.validation_config_name,
        )
        with open(config_path) as f:
            config = json.load(f)

        failures = []
        for table_spec in config.get("tables", []):
            table_name = table_spec["table"]
            suite_name = table_spec["expectation_suite"]

            logging.info(f"Validating {self.database}.{self.schema}.{table_name}")

            batch_kwargs = {
                "datasource": "snowflake_db",
                "data_asset_name": table_name,
                "query": f'SELECT * FROM "{self.database}"."{self.schema}"."{table_name}"',
            }

            batch = ge_context.get_batch(
                expectation_suite_name=suite_name,
                batch_kwargs=batch_kwargs,
            )

            results = ge_context.run_validation_operator(
                "action_list_operator",
                assets_to_validate=[batch],
            )

            if not results["success"]:
                msg = f"Warehouse validation failed for {table_name}"
                logging.error(msg)
                failures.append(msg)

        if failures and self.hard_fail:
            raise AirflowException(
                f"Warehouse validation failed: {len(failures)} table(s): {failures}"
            )
        elif failures:
            logging.warning(f"Soft failures: {failures}")
