-- Create a named file format for use with COPY INTO and stages.
-- Parameters: database, schema, format_name, format_type
CREATE OR REPLACE FILE FORMAT "{database}"."{schema}".{format_name}
    TYPE = '{format_type}'
    COMPRESSION = 'GZIP'
    FIELD_DELIMITER = ','
    RECORD_DELIMITER = '\n'
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    TRIM_SPACE = TRUE
    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
    NULL_IF = ('NULL', 'null', '');
