-- Aggregate all source-specific metric tables into a unified view.
--
-- This is the core aggregation query that joins metrics from every
-- ingested platform (search, display, social, video, retail, etc.)
-- into a single wide table keyed by (week, region_code, category_code).
--
-- Each source contributes its own columns (e.g., search_imp, display_spd).
-- NULL-safe COALESCE and LEFT JOINs ensure partial data doesn't drop rows.
--
-- Parameters: database, schema

CREATE OR REPLACE TABLE "{database}"."{schema}"."_UNIFIED_METRICS" AS
WITH base AS (
    SELECT DISTINCT
        WEEK,
        REGION_CODE,
        CATEGORY_CODE
    FROM (
        SELECT WEEK, REGION_CODE, CATEGORY_CODE FROM "{database}"."{schema}"."SEARCH_PLATFORM"
        UNION
        SELECT WEEK, REGION_CODE, CATEGORY_CODE FROM "{database}"."{schema}"."DISPLAY_PLATFORM"
        UNION
        SELECT WEEK, REGION_CODE, CATEGORY_CODE FROM "{database}"."{schema}"."SOCIAL_PLATFORM"
        UNION
        SELECT WEEK, REGION_CODE, CATEGORY_CODE FROM "{database}"."{schema}"."RETAIL_MEDIA"
        UNION
        SELECT WEEK, REGION_CODE, CATEGORY_CODE FROM "{database}"."{schema}"."VIDEO_PLATFORM"
    )
)
SELECT
    b.WEEK,
    b.REGION_CODE,
    b.CATEGORY_CODE,
    -- Search metrics
    COALESCE(s.SEARCH_IMP, 0) AS SEARCH_IMP,
    COALESCE(s.SEARCH_SPD, 0) AS SEARCH_SPD,
    COALESCE(s.SEARCH_CLICKS, 0) AS SEARCH_CLICKS,
    -- Display metrics
    COALESCE(d.DISPLAY_IMP, 0) AS DISPLAY_IMP,
    COALESCE(d.DISPLAY_SPD, 0) AS DISPLAY_SPD,
    -- Social metrics
    COALESCE(sc.SOCIAL_TOTAL_IMP, 0) AS SOCIAL_TOTAL_IMP,
    COALESCE(sc.SOCIAL_VIDEO_IMP, 0) AS SOCIAL_VIDEO_IMP,
    COALESCE(sc.SOCIAL_TOTAL_SPD, 0) AS SOCIAL_TOTAL_SPD,
    -- Retail media metrics
    COALESCE(r.RETAIL_IMP, 0) AS RETAIL_IMP,
    COALESCE(r.RETAIL_SPD, 0) AS RETAIL_SPD,
    -- Video platform metrics
    COALESCE(v.VIDEO_IMP, 0) AS VIDEO_IMP,
    COALESCE(v.VIDEO_SPD, 0) AS VIDEO_SPD,
    COALESCE(v.VIDEO_VIEWS, 0) AS VIDEO_VIEWS
FROM base b
LEFT JOIN "{database}"."{schema}"."SEARCH_PLATFORM" s
    ON b.WEEK = s.WEEK AND b.REGION_CODE = s.REGION_CODE AND b.CATEGORY_CODE = s.CATEGORY_CODE
LEFT JOIN "{database}"."{schema}"."DISPLAY_PLATFORM" d
    ON b.WEEK = d.WEEK AND b.REGION_CODE = d.REGION_CODE AND b.CATEGORY_CODE = d.CATEGORY_CODE
LEFT JOIN "{database}"."{schema}"."SOCIAL_PLATFORM" sc
    ON b.WEEK = sc.WEEK AND b.REGION_CODE = sc.REGION_CODE AND b.CATEGORY_CODE = sc.CATEGORY_CODE
LEFT JOIN "{database}"."{schema}"."RETAIL_MEDIA" r
    ON b.WEEK = r.WEEK AND b.REGION_CODE = r.REGION_CODE AND b.CATEGORY_CODE = r.CATEGORY_CODE
LEFT JOIN "{database}"."{schema}"."VIDEO_PLATFORM" v
    ON b.WEEK = v.WEEK AND b.REGION_CODE = v.REGION_CODE AND b.CATEGORY_CODE = v.CATEGORY_CODE;
