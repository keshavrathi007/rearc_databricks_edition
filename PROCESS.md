# rearc_databricks_edition
Rearc Data Quest – End-to-end Databricks data engineering project

# Rearc Data Quest – Databricks Edition

## 1. Project Overview

This project implements an end-to-end data engineering pipeline using Databricks to ingest, process, transform and analyze US productivity and population data.

The solution uses a Medallion Architecture with three layers:

- **Bronze:** Raw data ingestion and source preservation.
- **Silver:** Data cleaning, standardization and quality validation.
- **Gold:** Business-oriented analytical datasets implemented using both PySpark and SQL.

### Data Sources

**Bureau of Labor Statistics (BLS)**

Productivity data and supporting metadata are sourced from the BLS public time-series directory.

The ingestion process retrieves the available source files, including historical productivity observations and series metadata.

**DataUSA API**

Population data is retrieved through the DataUSA API and stored as a JSON source file.

## 2. Architecture

The project follows the Medallion Architecture.

### Bronze Layer – Raw Ingestion

The Bronze layer stores source data with minimal transformation.

Tables:

- `bronze_bls`
- `bronze_bls_series`
- `bronze_population`

Implementation decisions:

- Used a Unity Catalog Volume to store downloaded source files.
- Implemented BLS file ingestion with SHA256 checksum tracking.
- Maintained an ingestion manifest to support incremental processing.
- Preserved the original DataUSA JSON response.
- Used explicit schemas for BLS source files.
- Added source-file lineage information to ingested records.

The BLS historical file (`pr.data.1.AllData`) was selected as the canonical productivity source. The current file was retained separately because its records were already contained in the historical dataset. Combining both would introduce duplicate observations.

### Silver Layer – Data Standardization

The Silver layer converts raw records into structured, analytics-ready datasets.

Tables:

- `silver_bls`
- `silver_bls_series`
- `silver_population`

Transformations include:

- Removing unwanted whitespace.
- Standardizing column values.
- Converting year fields to integer types.
- Converting productivity values to double.
- Applying data-quality expectations.
- Filtering invalid records.
- Retaining source lineage.

An important source-specific consideration was the BLS period format.

The BLS data contains:

- Q01 – First quarter
- Q02 – Second quarter
- Q03 – Third quarter
- Q04 – Fourth quarter
- Q05 – Annual observation

Initially, the transformation retained only Q01–Q04. This excluded valid annual observations. The filter was subsequently corrected to retain Q05 and a `period_type` column was added to distinguish annual and quarterly observations.

### Gold Layer – Business Analytics

The Gold layer contains three analytical outputs.

Each analysis was implemented independently using PySpark and SQL.

#### Analysis 1: Population Statistics

Objective: Calculate the mean and sample standard deviation of US population between 2013 and 2018.

Output:
- `gold_population_statistics`
- `gold_population_statistics_sql`

Functions used:
- AVG
- STDDEV_SAMP
- COUNT
- MIN
- MAX

#### Analysis 2: Best Productivity Year

Objective: Identify the highest-performing year for each BLS productivity series.

Approach:

1. Exclude Q05 annual observations from the quarterly aggregation.
2. Group quarterly observations by series and year.
3. Calculate annual productivity totals using SUM.
4. Rank years within each series.
5. Select the highest-ranked year.
6. Join the BLS series metadata to retrieve descriptive titles.

Output:
- `gold_best_productivity_year`
- `gold_best_productivity_year_sql`

A deterministic tie-breaking rule selects the earliest year when annual totals are equal.

#### Analysis 3: Productivity and Population Trend

Objective: Analyze the quarterly productivity trend for BLS series `PRS30006032` alongside US population.

Approach:

1. Filter the required productivity series.
2. Retain quarterly observations Q01–Q04.
3. Select US population records.
4. Join productivity and population using the year.
5. Use a LEFT JOIN to preserve productivity observations when population data is unavailable.

Output:
- `gold_productivity_population_trend`
- `gold_productivity_population_trend_sql`

## 3. Technology Stack

| Component | Technology |
|---|---|
| Data processing | PySpark |
| Analytical queries | Spark SQL |
| Data platform | Databricks |
| Storage | Delta Lake |
| Governance | Unity Catalog |
| Pipeline orchestration | Lakeflow Spark Declarative Pipelines |
| External source | BLS public data directory |
| API source | DataUSA |
| Data format | CSV/TSV and JSON |
| Data quality | Pipeline expectations and SQL validation |
| Incremental ingestion | SHA256 checksum manifest |

## 4. Architecture Decisions and Trade-offs

### Why Medallion Architecture?

The Medallion Architecture separates ingestion, cleaning and business transformations.

This provides:

- Clear separation of responsibilities.
- Easier debugging and troubleshooting.
- Reusable standardized datasets.
- Better traceability from raw sources to analytical outputs.
- Independent validation at each processing layer.

### Why PySpark and SQL?

PySpark was used as the primary implementation language for pipeline transformations because it supports reusable functions, programmatic data processing and scalable transformations.

SQL was implemented independently for the three analytical requirements.

This allowed the results to be compared and provided an alternative implementation for analytical users.

### Why SHA256 Checksums?

The BLS ingestion process uses SHA256 checksums and an ingestion manifest to identify source-file changes.

This helps avoid unnecessary downloads and supports safe reruns.

### Why Preserve Raw Data?

Original source files are retained in the Bronze Volume so that transformations can be reproduced and data can be reprocessed without repeatedly downloading external sources.

## 5. Trade-offs and Production Considerations

The implementation is designed for the assignment's data volume and requirements. A production implementation would require additional capabilities.

### Schema Drift

The source files currently use defined schemas.

For a production system, I would implement schema-version tracking, automated schema comparison and alerts when unexpected columns or data types appear.

### Data Volume

The current dataset is relatively small.

For larger datasets, I would evaluate incremental ingestion, partitioning strategies, file compaction and appropriate compute sizing.

### Cost Optimization

For production workloads, I would consider job compute or serverless execution where appropriate, workload scheduling, autoscaling and monitoring of compute utilization.

### Access Control

Unity Catalog provides a foundation for centralized governance.

For production, I would introduce role-based access control, least-privilege permissions and appropriate separation of development and production environments.

### Monitoring

I would add pipeline failure notifications, data freshness checks, ingestion metrics, data-quality dashboards and centralized logging.

### DataUSA Population Coverage

The retrieved population response contains 11 annual observations, with 2020 absent.

The implementation preserves the available source observations rather than inventing or interpolating missing population values.

The LEFT JOIN in the productivity trend analysis preserves productivity records even when a population observation is unavailable.

## 6. Validation and Testing

Validation was performed at each layer.

### Bronze

- Verified source-file ingestion.
- Verified BLS historical data row counts.
- Compared current and historical BLS datasets.
- Inspected source schemas and metadata.
- Verified population JSON ingestion.

### Silver

Final BLS Silver record count: 92,449.

| Table | Records |
|---|---:|
| silver_bls | 92,449 |
| silver_bls_series | 337 |
| silver_population | 11 |

Validated the BLS period distribution:

| Period | Records |
|---|---:|
| Q01 | 18,162 |
| Q02 | 18,241 |
| Q03 | 18,241 |
| Q04 | 17,958 |
| Q05 | 19,847 |

The Q05 records were retained as annual observations.

### Gold

The SQL and PySpark implementations produced matching record counts.

| Analytical output | PySpark | SQL |
|---|---:|---:|
| Population statistics | 1 | 1 |
| Best productivity year | 283 | 283 |
| Productivity/population trend | 158 | 158 |

Value-level reconciliation should also be performed before final submission.

## 7. Retrospective

The most challenging part of the implementation was understanding the source-data structure and ensuring that valid records were not unintentionally excluded.

One important issue involved BLS period values. Initially, the Silver transformation filtered for Q01–Q04 and unintentionally excluded Q05. Investigation showed that Q05 represented annual observations rather than another quarter.

The transformation was corrected to preserve all five period values and distinguish annual from quarterly observations.

Another consideration was the relationship between the current and historical BLS files. Comparing their business keys established that the current dataset was already contained in the historical dataset, avoiding unnecessary duplication.

The DataUSA response also required flattening a nested JSON structure before it could be used effectively in downstream transformations.

These challenges reinforced the importance of inspecting source data, validating assumptions and checking record counts at every stage rather than relying only on successful pipeline execution.

## 8. Execution Flow

The project can be executed in the following order:

1. Run the BLS and DataUSA ingestion process.
2. Verify source files in the Unity Catalog Volume.
3. Execute `rearc_bronze_pipeline`.
4. Validate Bronze tables.
5. Execute `rearc_silver_pipeline`.
6. Validate Silver tables and data-quality checks.
7. Execute `rearc_gold_pipeline`.
8. Execute the three independent SQL analytical implementations.
9. Compare SQL and PySpark outputs.

## 9. Conclusion

The project demonstrates an end-to-end data engineering workflow using Databricks, PySpark, SQL, Delta Lake and Unity Catalog.

The implementation covers external data ingestion, incremental file processing, structured transformations, data-quality validation and analytical data modeling using the Medallion Architecture.
