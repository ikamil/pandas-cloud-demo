"""
Central constants for Airflow DAGs and pipeline configuration.
Defines connection IDs, bucket names, database references, and stage names
used across all data pipelines.
"""

# --- Cloud Storage ---
S3_CONNECTION_ID = 'project_s3'
AWS_CONNECTION_ID = 'aws_default'
DATA_LAKE_BUCKET = 'analytics-data-lake'
PIPELINE_BUCKET = 'analytics-pipeline'

# --- SFTP ---
VENDOR_SFTP_CONNECTION_ID = 'vendor_sftp'

# --- Snowflake Data Warehouse ---
SNOWFLAKE_DV_CONN_ID = 'sf_conn_data_vault'
SNOWFLAKE_PIPELINE_CONN_ID = 'snowflake_pipeline'
SF_STORAGE_INTEGRATION = 'prod_s3_integration'

# --- Databases ---
DATA_VAULT_DB = 'ANALYTICS_DATA_VAULT_DEV'
PIPELINE_DB = 'ANALYTICS_PIPELINE_DEV'
REPORTING_DB = 'ANALYTICS_REPORTING_DEV'

# --- Schemas ---
DATA_VAULT_SCHEMA = 'DATAVAULT_V1'
DATA_VAULT_ROOT_FOLDER = 'data_vault'

# --- Snowflake Stages ---
S3_STAGE = 'S3_ANALYTICS_STAGE'
PIPELINE_STAGE = 'PIPELINE_STAGE'
SF_PROFILE = 'DEV'
