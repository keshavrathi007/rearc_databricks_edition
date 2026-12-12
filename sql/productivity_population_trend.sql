CREATE OR REPLACE TABLE rearc_catalog.gold.gold_productivity_population_trend_sql AS
SELECT
    b.series_id,
    b.year,
    b.period,
    b.value AS productivity_value,
    p.Population AS population
FROM rearc_catalog.silver.silver_bls b
LEFT JOIN rearc_catalog.silver.silver_population p
    ON b.year = p.Year
   AND p.Nation = 'United States'
WHERE b.series_id = 'PRS30006032'
  AND b.period IN ('Q01', 'Q02', 'Q03', 'Q04');
