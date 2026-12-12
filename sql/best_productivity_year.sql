CREATE OR REPLACE TABLE rearc_catalog.gold.gold_best_productivity_year_sql AS
WITH annual_productivity AS (
    SELECT
        series_id,
        year,
        SUM(value) AS annual_productivity_total,
        COUNT(*) AS quarter_count
    FROM rearc_catalog.silver.silver_bls
    WHERE period IN ('Q01', 'Q02', 'Q03', 'Q04')
    GROUP BY series_id, year
),
ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY series_id
            ORDER BY annual_productivity_total DESC, year ASC
        ) AS year_rank
    FROM annual_productivity
)
SELECT
    r.series_id,
    s.series_title,
    r.year,
    r.annual_productivity_total,
    r.quarter_count,
    r.year_rank
FROM ranked r
LEFT JOIN rearc_catalog.silver.silver_bls_series s
    ON r.series_id = s.series_id
WHERE r.year_rank = 1;
