-- Create a Snowflake external stage pointing to S3.
-- Uses storage integration (no explicit credentials in SQL).
-- Parameters: database, schema, stage_name, s3_bucket, storage_integration
CREATE OR REPLACE STAGE "{database}"."{schema}".{stage_name}
    STORAGE_INTEGRATION = {storage_integration}
    URL = 's3://{s3_bucket}/'
    FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"');
