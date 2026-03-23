-- Create a pivot table aggregating metrics by category and time period.
--
-- Pivot tables are the final analytical layer consumed by
-- reporting tools and PowerPoint generators.
--
-- Parameters: database, schema, table_name, source_table

CREATE OR REPLACE TABLE "{database}"."{schema}"."{table_name}" AS
SELECT
    CATEGORY_CODE,
    DATE_TRUNC('WEEK', WEEK) AS WEEK_START,
    DATE_TRUNC('MONTH', WEEK) AS MONTH_START,
    DATE_TRUNC('QUARTER', WEEK) AS QUARTER_START,
    SUM(SEARCH_IMP) AS SEARCH_IMP,
    SUM(SEARCH_SPD) AS SEARCH_SPD,
    SUM(DISPLAY_IMP) AS DISPLAY_IMP,
    SUM(DISPLAY_SPD) AS DISPLAY_SPD,
    SUM(SOCIAL_TOTAL_IMP) AS SOCIAL_TOTAL_IMP,
    SUM(SOCIAL_TOTAL_SPD) AS SOCIAL_TOTAL_SPD,
    SUM(RETAIL_IMP) AS RETAIL_IMP,
    SUM(RETAIL_SPD) AS RETAIL_SPD,
    SUM(VIDEO_IMP) AS VIDEO_IMP,
    SUM(VIDEO_SPD) AS VIDEO_SPD,
    SUM(SEARCH_SPD + DISPLAY_SPD + SOCIAL_TOTAL_SPD + RETAIL_SPD + VIDEO_SPD) AS TOTAL_SPEND,
    SUM(SEARCH_IMP + DISPLAY_IMP + SOCIAL_TOTAL_IMP + RETAIL_IMP + VIDEO_IMP) AS TOTAL_IMPRESSIONS
FROM "{database}"."{schema}"."{source_table}"
GROUP BY 1, 2, 3, 4
ORDER BY CATEGORY_CODE, WEEK_START;
