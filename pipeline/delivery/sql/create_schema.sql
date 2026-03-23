-- Create a Snowflake schema for the delivery layer.
-- Parameters: database, schema, or_replace, if_not_exists
CREATE {or_replace} SCHEMA {if_not_exists} "{database}"."{schema}";
