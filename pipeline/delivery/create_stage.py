"""
Snowflake external stage creation operator.

Creates a Snowflake stage pointing to an S3 bucket for COPY INTO operations.
Supports both AWS credential-based and storage integration authentication.
"""
from airflow.contrib.operators.snowflake_operator import SnowflakeOperator
from airflow.hooks.S3_hook import S3Hook
from airflow.utils.decorators import apply_defaults

from pipeline.delivery.utils import read_sql


class CreateStageSnowflakeOperator(SnowflakeOperator):
    """Create a Snowflake external stage pointing to S3.

    Uses either explicit AWS credentials or a Snowflake storage integration
    for authentication to S3.
    """

    @apply_defaults
    def __init__(
        self,
        stage_name,
        s3_conn_id=None,
        s3_bucket=None,
        storage_integration=None,
        *args,
        **kwargs,
    ):
        super().__init__(sql=None, *args, **kwargs)
        self.stage_name = stage_name
        self.s3_conn_id = s3_conn_id
        self.s3_bucket = s3_bucket or "analytics-pipeline"
        self.storage_integration = storage_integration

    def pre_execute(self, context):
        if self.storage_integration:
            self.sql = read_sql(
                "create_stage.sql",
                database=self.database,
                schema=self.schema,
                stage_name=self.stage_name,
                s3_bucket=self.s3_bucket,
                storage_integration=self.storage_integration,
            )
        else:
            s3_hook = S3Hook(self.s3_conn_id)
            credentials = s3_hook.get_credentials()
            self.sql = read_sql(
                "create_stage_credentials.sql",
                database=self.database,
                schema=self.schema,
                stage_name=self.stage_name,
                s3_bucket=self.s3_bucket,
                aws_key_id=credentials.access_key,
                aws_secret_key=credentials.secret_key,
            )
