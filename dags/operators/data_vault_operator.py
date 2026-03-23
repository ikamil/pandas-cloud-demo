"""
Data Vault loading operator.

Reads a YAML configuration file that defines the mapping between
source data and Data Vault 2.0 structures (Hubs, Links, Satellites).
Generates and executes Snowflake SQL to load data into the vault.

Supports loading from:
  - S3 external stages (for bulk file ingestion)
  - Existing Snowflake tables (for table-to-table transforms)

The YAML config defines:
  - Constants (platform, channel, media type)
  - Hub entity mappings (business keys -> hash keys)
  - Link relationship mappings
  - Satellite attribute mappings (measures, descriptive data)
"""
import logging
import os
from abc import ABC
from copy import copy
from functools import wraps
from typing import Callable

import yaml
from airflow.models import BaseOperator
from airflow.contrib.hooks.snowflake_hook import SnowflakeHook
from airflow.utils.decorators import apply_defaults
from jinja2 import Template


class FromStatement:
    """Represents the FROM clause source for Data Vault loading."""

    stage_keys = {"stage", "stage_path", "pattern", "file_format"}
    table_keys = {"from_database", "from_schema", "from_table"}

    def __call__(self, target: Callable):
        @wraps(target)
        def wrapper(*args, **kwargs):
            new_kwargs = copy(kwargs)
            if self.stage_keys.issubset(kwargs.keys()):
                new_kwargs["from_statement"] = FromStatement.Stage(
                    stage=kwargs["stage"],
                    stage_path=kwargs["stage_path"],
                    pattern=kwargs["pattern"],
                    file_format=kwargs["file_format"],
                )
                for key in self.stage_keys:
                    del new_kwargs[key]
            elif self.table_keys.issubset(kwargs.keys()):
                new_kwargs["from_statement"] = FromStatement.Table(
                    database=kwargs["from_database"],
                    schema=kwargs["from_schema"],
                    table=kwargs["from_table"],
                )
                for key in self.table_keys:
                    del new_kwargs[key]
            return target(*args, **new_kwargs)
        return wrapper

    class Source(ABC):
        @property
        def value(self) -> str:
            raise NotImplementedError()

        def __str__(self):
            return self.value

    class Stage(Source):
        """Load from an S3 external stage."""
        def __init__(self, stage, stage_path, pattern, file_format):
            self.stage = stage
            self.stage_path = stage_path
            self.pattern = pattern
            self.file_format = file_format

        @property
        def value(self) -> str:
            return (
                f"@{self.stage}/{self.stage_path}  "
                f"(PATTERN => '{self.pattern}', FILE_FORMAT => '{self.file_format}')"
            )

    class Table(Source):
        """Load from an existing Snowflake table."""
        def __init__(self, database, schema, table):
            self.database = database
            self.schema = schema
            self.table = table

        @property
        def value(self) -> str:
            return f"{self.database}.{self.schema}.{self.table}"


class DataVaultOperator(BaseOperator):
    """Load data into a Data Vault 2.0 schema from YAML config.

    The YAML config file defines:
      constants:
        platform: "retail_media"
        channel: "display"

      hub:
        h_category:
          business_key: $4      # column position in CSV
          hash_key: "MD5(...)"

      link:
        nhl_platform_category_occurrence:
          hub_refs: [h_category, h_platform]

      satellite:
        lsat_occurrence:
          measures:
            impressions: $7
            spend: $8
    """

    @apply_defaults
    @FromStatement()
    def __init__(
        self,
        snowflake_conn_id,
        config_file,
        database,
        schema,
        from_statement=None,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.snowflake_conn_id = snowflake_conn_id
        self.config_file = config_file
        self.database = database
        self.schema = schema
        self.from_statement = from_statement

    def execute(self, context):
        # Load YAML configuration
        config_dir = os.path.join(
            os.path.dirname(__file__), "..", "..", "data_vault_config"
        )
        config_path = os.path.join(config_dir, self.config_file)

        with open(config_path) as f:
            config = yaml.safe_load(f)

        hook = SnowflakeHook(snowflake_conn_id=self.snowflake_conn_id)

        # Generate and execute SQL for each DV entity type
        for entity_type in ["hub", "link", "satellite"]:
            if entity_type not in config:
                continue

            for entity_name, entity_config in config[entity_type].items():
                sql = self._generate_sql(entity_type, entity_name, entity_config, config)
                logging.info(f"Loading {entity_type}: {entity_name}")
                hook.run(sql)

    def _generate_sql(self, entity_type, entity_name, entity_config, full_config):
        """Generate INSERT/MERGE SQL for a Data Vault entity."""
        table = f'"{self.database}"."{self.schema}"."{entity_name.upper()}"'
        from_clause = str(self.from_statement) if self.from_statement else ""

        if entity_type == "hub":
            return f"""
                INSERT INTO {table} (hash_key, load_date, record_source, business_key)
                SELECT DISTINCT
                    MD5({entity_config['business_key']}),
                    CURRENT_TIMESTAMP(),
                    '{full_config.get("constants", {}).get("platform", "unknown")}',
                    {entity_config['business_key']}
                FROM {from_clause}
                WHERE {entity_config['business_key']} IS NOT NULL;
            """
        elif entity_type == "satellite":
            measures = entity_config.get("measures", {})
            select_cols = ", ".join(
                f"{col_ref} AS {col_name}" for col_name, col_ref in measures.items()
            )
            return f"""
                INSERT INTO {table} (hash_key, load_date, {', '.join(measures.keys())})
                SELECT
                    MD5(CONCAT_WS('|', {', '.join(measures.values())})),
                    CURRENT_TIMESTAMP(),
                    {select_cols}
                FROM {from_clause};
            """
        return f"-- Skipping {entity_type}: {entity_name}"
