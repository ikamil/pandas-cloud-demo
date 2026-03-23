"""
Source data validation operator using Great Expectations.

Validates data files in S3 against predefined expectation suites
before they enter the data warehouse. Failed validations can:
  - Block the pipeline (hard_fail=True)
  - Move bad files to an error folder
  - Send alerts via Sentry/Slack

Pattern: Extract -> Validate (this) -> Transform -> Load -> Validate (warehouse)
"""
import json
import logging

from airflow import AirflowException
from airflow.hooks.S3_hook import S3Hook
from airflow.models.baseoperator import BaseOperator
from airflow.utils.decorators import apply_defaults
from great_expectations import DataContext


class SourceDataValidationOperator(BaseOperator):
    """Validate source data files in S3 using Great Expectations.

    Features:
      - Matches S3 keys by prefix and suffix
      - Loads validation config from JSON
      - Runs GE expectation suites against each file
      - Optionally fails the task on validation errors
      - Moves invalid files to error folder
      - Sends error reports to monitoring
    """

    @apply_defaults
    def __init__(
        self,
        s3_conn_id: str,
        src_bucket_name: str,
        validation_config: str,
        build_datadocs: bool = True,
        ge_src_key_prefix: str = None,
        hard_fail: bool = True,
        allow_empty_folder: bool = False,
        processed_folder: str = None,
        error_folder: str = None,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.s3_conn_id = s3_conn_id
        self.src_bucket_name = src_bucket_name
        self.validation_config = self._load_config(validation_config)
        self.build_datadocs = build_datadocs
        self.ge_src_key_prefix = ge_src_key_prefix
        self.hard_fail = hard_fail
        self.allow_empty_folder = allow_empty_folder
        self.processed_folder = processed_folder
        self.error_folder = error_folder

    @staticmethod
    def _load_config(config_name):
        """Load validation config from the GE configs directory."""
        import os
        config_path = os.path.join(
            os.path.dirname(__file__), "..", "..", "great_expectations", "configs", config_name
        )
        with open(config_path) as f:
            return json.load(f)

    def _get_matching_s3_keys(self, file_spec: dict, ignore_keys: list):
        """Yield S3 keys matching the file specification."""
        s3_hook = S3Hook(self.s3_conn_id)
        prefix = self.ge_src_key_prefix or file_spec.get("prefix", "")
        suffix = file_spec.get("suffix", "")

        keys = s3_hook.list_keys(self.src_bucket_name, prefix=prefix)
        if not keys and self.allow_empty_folder:
            return

        for key in keys or []:
            if key.endswith(suffix) and not any(ik in key for ik in ignore_keys):
                yield key

    def execute(self, context):
        ge_context = DataContext()
        failures = []

        for file_spec in self.validation_config.get("files", []):
            suite_name = file_spec["expectation_suite"]
            ignore_keys = file_spec.get("ignore_keys", [])

            for key in self._get_matching_s3_keys(file_spec, ignore_keys):
                logging.info(f"Validating {key} with suite {suite_name}")

                batch_kwargs = {
                    "datasource": "pandas_s3",
                    "data_asset_name": "source_data",
                    "s3": f"s3://{self.src_bucket_name}/{key}",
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
                    msg = f"Validation failed for {key}"
                    logging.error(msg)
                    failures.append(msg)

                    if self.error_folder:
                        self._move_to_error(key)

        if failures and self.hard_fail:
            raise AirflowException(
                f"Validation failed for {len(failures)} file(s): {failures}"
            )

    def _move_to_error(self, key):
        """Move a failed file to the error folder."""
        import os
        s3_hook = S3Hook(self.s3_conn_id)
        dest = os.path.join(self.error_folder, os.path.basename(key))
        s3_hook.copy_object(source_bucket_key=key, dest_bucket_key=dest)
