-- Create a table from S3 data using Snowflake external stage.
-- Auto-generated from detected column structure.
-- Parameters: database, schema, table_name, or_replace, if_not_exists,
--             select_columns, stage, s3_prefix, file_format, file_pattern

CREATE {or_replace} TABLE {if_not_exists} "{database}"."{schema}"."{table_name}" AS
SELECT
{select_columns}
FROM @"{database}"."{schema}".{stage}/{s3_prefix}
(FILE_FORMAT => '"{database}"."{schema}".{file_format}',
 PATTERN => '{file_pattern}');
