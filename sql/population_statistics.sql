CREATE OR REPLACE TABLE rearc_catalog.gold.gold_population_statistics_sql AS
SELECT
    COUNT(*) AS year_count,
    AVG(Population) AS mean_population,
    STDDEV_SAMP(Population) AS stddev_population,
    MIN(Year) AS first_year,
    MAX(Year) AS last_year
FROM rearc_catalog.silver.silver_population
WHERE Nation = 'United States'
  AND Year BETWEEN 2013 AND 2018;
