# Databricks notebook source
print("Rearc Data Quest - Starting!")

catalog = "rearc_catalog"
volume_path = "/Volumes/rearc_catalog/bronze/raw_data/"

print("Catalog:", catalog)
print("Volume:", volume_path)

display(dbutils.fs.ls(volume_path))

# COMMAND ----------


from urllib.parse import urljoin, urlparse
from pathlib import PurePosixPath

# Extract file links from BLS directory
file_urls = []

for link in parser.links:

    # Resolve relative and absolute links
    full_url = urljoin(BLS_URL, link)

    parsed_url = urlparse(full_url)

    # Extract filename
    filename = PurePosixPath(parsed_url.path).name

    # Accept only direct files from our BLS directory
    if (
        parsed_url.netloc == urlparse(BLS_URL).netloc
        and parsed_url.path.startswith("/pub/time.series/pr/")
        and filename
        and parsed_url.path != "/pub/time.series/pr/"
        and not filename.endswith("/")
    ):
        file_urls.append(full_url)

# Remove duplicates and sort
file_urls = sorted(set(file_urls))

print("Total discovered files:", len(file_urls))

print("\nDiscovered BLS files:")
for url in file_urls:
    print(url)


# COMMAND ----------


import os
import hashlib
from pathlib import Path

# Find pr.class from dynamically discovered files
test_url = next(
    url for url in file_urls
    if url.endswith("/pr.class")
)

# Destination inside Unity Catalog Volume
BLS_FOLDER = "/Volumes/rearc_catalog/bronze/raw_data/bls"

os.makedirs(BLS_FOLDER, exist_ok=True)

# Download the file
download_response = requests.get(
    test_url,
    headers=headers,
    timeout=30
)

download_response.raise_for_status()

# Save the original bytes
filename = test_url.rsplit("/", 1)[-1]
destination = os.path.join(BLS_FOLDER, filename)

with open(destination, "wb") as f:
    f.write(download_response.content)

# Calculate SHA-256 checksum
checksum = hashlib.sha256(
    download_response.content
).hexdigest()

print("Download successful!")
print("Filename:", filename)
print("Destination:", destination)
print("File size:", len(download_response.content), "bytes")
print("SHA-256:", checksum)


# COMMAND ----------

with open(destination, "r", encoding="utf-8") as f:
    print(f.read())

# COMMAND ----------

import os

# BLS storage directories
BLS_FOLDER = "/Volumes/rearc_catalog/bronze/raw_data/bls"
MANIFEST_FOLDER = "/Volumes/rearc_catalog/bronze/raw_data/manifests"

os.makedirs(BLS_FOLDER, exist_ok=True)
os.makedirs(MANIFEST_FOLDER, exist_ok=True)

MANIFEST_PATH = os.path.join(
    MANIFEST_FOLDER,
    "bls_ingestion_manifest.json"
)

print("BLS folder:", BLS_FOLDER)
print("Manifest folder:", MANIFEST_FOLDER)
print("Folder setup completed!")

# COMMAND ----------


import json
import time
import hashlib
import requests
from datetime import datetime, timezone
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Configure retry mechanism
session = requests.Session()

retry_strategy = Retry(
    total=3,
    backoff_factor=2,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET"]
)

adapter = HTTPAdapter(max_retries=retry_strategy)

session.mount("https://", adapter)
session.headers.update(headers)

# Load existing manifest
if os.path.exists(MANIFEST_PATH):
    with open(MANIFEST_PATH, "r") as f:
        manifest = json.load(f)
else:
    manifest = {}

# Track ingestion results
downloaded = 0
skipped = 0
failed = 0

for url in file_urls:

    filename = url.rsplit("/", 1)[-1]
    destination = os.path.join(BLS_FOLDER, filename)

    try:
        response = session.get(url, timeout=60)
        response.raise_for_status()

        # Calculate SHA-256 checksum
        content = response.content
        checksum = hashlib.sha256(content).hexdigest()

        previous = manifest.get(filename, {})

        # Skip unchanged files
        if (
            os.path.exists(destination)
            and previous.get("checksum") == checksum
        ):
            print(f"SKIPPED: {filename}")
            skipped += 1
            continue

        # Write to temporary file first
        temp_path = destination + ".tmp"

        with open(temp_path, "wb") as f:
            f.write(content)

        # Publish completed download
        os.replace(temp_path, destination)

        # Update manifest
        manifest[filename] = {
            "source_url": url,
            "checksum": checksum,
            "file_size": len(content),
            "last_modified": response.headers.get("Last-Modified"),
            "ingested_at": datetime.now(timezone.utc).isoformat(),
            "status": "SUCCESS"
        }

        downloaded += 1
        print(f"DOWNLOADED: {filename}")

    except Exception as e:
        failed += 1
        print(f"FAILED: {filename} | {str(e)}")

# Persist manifest
with open(MANIFEST_PATH, "w") as f:
    json.dump(manifest, f, indent=4)

print("\n========== INGESTION SUMMARY ==========")
print("Downloaded:", downloaded)
print("Skipped:", skipped)
print("Failed:", failed)
print("Total discovered:", len(file_urls))


# COMMAND ----------

display(
    dbutils.fs.ls(
        "/Volumes/rearc_catalog/bronze/raw_data/bls/"
    )
)

print("\nManifest:")
with open(MANIFEST_PATH, "r") as f:
    print(f.read())

# COMMAND ----------

import os

POPULATION_FOLDER = (
    "/Volumes/rearc_catalog/bronze/raw_data/population"
)

os.makedirs(POPULATION_FOLDER, exist_ok=True)

print("Population folder created!")

# COMMAND ----------


import requests
import json
import os
import hashlib
from datetime import datetime, timezone

# 1. Define storage location
POPULATION_FOLDER = (
    "/Volumes/rearc_catalog/bronze/raw_data/population"
)

# 2. Create folder if it doesn't exist
os.makedirs(POPULATION_FOLDER, exist_ok=True)

# 3. DataUSA API
POPULATION_API_URL = (
    "https://honolulu-api.datausa.io/tesseract/data.jsonrecords"
    "?cube=acs_yg_total_population_1"
    "&drilldowns=Year%2CNation"
    "&locale=en"
    "&measures=Population"
)

# 4. Request data
population_response = requests.get(
    POPULATION_API_URL,
    headers={"User-Agent": headers["User-Agent"]},
    timeout=60
)

population_response.raise_for_status()

# 5. Parse JSON
population_json = population_response.json()

# 6. Validate response
assert isinstance(population_json, dict)
assert "data" in population_json
assert len(population_json["data"]) > 0

# 7. Save original JSON response
POPULATION_PATH = os.path.join(
    POPULATION_FOLDER,
    "population.json"
)

temp_path = POPULATION_PATH + ".tmp"

with open(temp_path, "w", encoding="utf-8") as f:
    json.dump(population_json, f, ensure_ascii=False)

# 8. Publish downloaded file
os.replace(temp_path, POPULATION_PATH)

# 9. Calculate checksum
with open(POPULATION_PATH, "rb") as f:
    population_checksum = hashlib.sha256(
        f.read()
    ).hexdigest()

# 10. Display ingestion results
print("Population ingestion successful!")
print("Records:", len(population_json["data"]))
print("File:", POPULATION_PATH)
print("SHA-256:", population_checksum)
print(
    "Ingested at:",
    datetime.now(timezone.utc).isoformat()
)


# COMMAND ----------

display(
    dbutils.fs.ls(
        "/Volumes/rearc_catalog/bronze/raw_data/population/"
    )
)

# COMMAND ----------

# Read BLS documentation
BLS_DOC_PATH = (
    "/Volumes/rearc_catalog/bronze/raw_data/bls/pr.txt"
)

documentation = dbutils.fs.head(
    BLS_DOC_PATH,
    12000
)

print(documentation)

# COMMAND ----------

BLS_DATA_PATH = (
    "/Volumes/rearc_catalog/bronze/raw_data/bls/pr.data.1.AllData"
)

# Read tab-delimited BLS data
bls_raw = (
    spark.read
    .option("header", True)
    .option("sep", "\t")
    .option("inferSchema", False)
    .csv(BLS_DATA_PATH)
)

print("BLS columns:")
print(bls_raw.columns)

print("\nBLS schema:")
bls_raw.printSchema()

print("\nFirst 10 records:")
display(bls_raw.limit(10))

# COMMAND ----------

BLS_SERIES_PATH = (
    "/Volumes/rearc_catalog/bronze/raw_data/bls/pr.series"
)

bls_series = (
    spark.read
    .option("header", True)
    .option("sep", "\t")
    .option("inferSchema", False)
    .csv(BLS_SERIES_PATH)
)

print("Series metadata columns:")
print(bls_series.columns)

print("\nSeries metadata schema:")
bls_series.printSchema()

display(bls_series.limit(10))

# COMMAND ----------

print("Population response keys:")
print(population_json.keys())

print("\nNumber of records:")
print(len(population_json["data"]))

print("\nFirst five records:")

for record in population_json["data"][:5]:
    print(record)

# COMMAND ----------


from pyspark.sql import functions as F

# 1. Profile BLS productivity data
print("========== BLS DATA PROFILE ==========")

print("Columns:", bls_raw.columns)
print("Total records:", bls_raw.count())

print("\nSchema:")
bls_raw.printSchema()

print("\nSample records:")
display(bls_raw.limit(5))

# 2. Profile BLS series metadata
print("\n========== BLS SERIES PROFILE ==========")

print("Columns:", bls_series.columns)
print("Total series records:", bls_series.count())

print("\nSchema:")
bls_series.printSchema()

display(bls_series.limit(5))

# 3. Check duplicate business keys
print("\n========== DUPLICATE CHECK ==========")

duplicates = (
    bls_raw
    .groupBy("series_id        ", "year", "period")
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate business keys:", duplicates.count())

display(duplicates.limit(10))

# 4. Profile population data
print("\n========== POPULATION PROFILE ==========")

print("Population records:", len(population_json["data"]))

print("Population fields:")
print(population_json["data"][0].keys())

print("\nSample population records:")
for record in population_json["data"][:5]:
    print(record)


# COMMAND ----------


from pyspark.sql import functions as F

# Normalize BLS series column names
bls_series = bls_series.toDF(
    *[column.strip() for column in bls_series.columns]
)

# Trim whitespace from all string columns
for column_name, data_type in bls_series.dtypes:
    if data_type == "string":
        bls_series = bls_series.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )

print("Normalized columns:")
print(bls_series.columns)

print("\nUpdated schema:")
bls_series.printSchema()

print("\nSample series metadata:")
display(bls_series.select(
    "series_id",
    "series_title",
    "sector_code",
    "measure_code",
    "seasonal",
    "begin_year",
    "end_year"
).limit(10))


# COMMAND ----------

BLS_CURRENT_PATH = (
    "/Volumes/rearc_catalog/bronze/raw_data/bls/pr.data.0.Current"
)

bls_current = (
    spark.read
    .option("header", True)
    .option("sep", "\t")
    .option("inferSchema", False)
    .csv(BLS_CURRENT_PATH)
)

print("Historical file records:", bls_raw.count())
print("Current file records:", bls_current.count())

print("\nHistorical columns:")
print(bls_raw.columns)

print("\nCurrent columns:")
print(bls_current.columns)

print("\nCurrent file sample:")
display(bls_current.limit(5))

# COMMAND ----------


from pyspark.sql import functions as F

def normalize_bls_columns(df):
    # Remove whitespace from column names
    df = df.toDF(*[c.strip() for c in df.columns])

    # Remove whitespace from string values
    for column_name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(
                column_name,
                F.trim(F.col(column_name))
            )

    return df

bls_raw = normalize_bls_columns(bls_raw)
bls_current = normalize_bls_columns(bls_current)

print("Historical columns:", bls_raw.columns)
print("Current columns:", bls_current.columns)

bls_raw.printSchema()


# COMMAND ----------


# Select business keys from each dataset
historical_keys = bls_raw.select(
    "series_id", "year", "period"
).distinct()

current_keys = bls_current.select(
    "series_id", "year", "period"
).distinct()

# Records present in both datasets
overlapping = historical_keys.join(
    current_keys,
    ["series_id", "year", "period"],
    "inner"
)

# Records only in current dataset
current_only = current_keys.join(
    historical_keys,
    ["series_id", "year", "period"],
    "left_anti"
)

# Records only in historical dataset
historical_only = historical_keys.join(
    current_keys,
    ["series_id", "year", "period"],
    "left_anti"
)

print("Historical distinct keys:", historical_keys.count())
print("Current distinct keys:", current_keys.count())
print("Overlapping keys:", overlapping.count())
print("Current-only keys:", current_only.count())
print("Historical-only keys:", historical_only.count())


# COMMAND ----------

h = bls_raw.alias("h")
c = bls_current.alias("c")

conflicts = (
    h.join(
        c,
        (
            (F.col("h.series_id") == F.col("c.series_id")) &
            (F.col("h.year") == F.col("c.year")) &
            (F.col("h.period") == F.col("c.period"))
        ),
        "inner"
    )
    .filter(
        ~F.col("h.value").eqNullSafe(F.col("c.value"))
    )
)

print("Conflicting values:", conflicts.count())
display(conflicts.limit(10))

# COMMAND ----------


from pyspark.sql import functions as F

# Check null values
print("========== BLS NULL CHECK ==========")

bls_raw.select([
    F.count(
        F.when(F.col(c).isNull(), c)
    ).alias(c)
    for c in bls_raw.columns
]).show()

# Check duplicate business keys
print("========== DUPLICATE CHECK ==========")

duplicate_count = (
    bls_raw
    .groupBy("series_id", "year", "period")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print("Duplicate business keys:", duplicate_count)

# Check period distribution
print("========== PERIOD DISTRIBUTION ==========")

display(
    bls_raw.groupBy("period")
    .count()
    .orderBy("period")
)

# Check year range
print("========== YEAR RANGE ==========")

bls_raw.select(
    F.min("year").alias("min_year"),
    F.max("year").alias("max_year")
).show()


# COMMAND ----------

print("========== POPULATION DATA ==========")

population_df = spark.createDataFrame(
    population_json["data"]
)

population_df.printSchema()

print("Total population records:", population_df.count())

display(population_df.limit(10))

print("Null values:")
population_df.select([
    F.count(
        F.when(F.col(c).isNull(), c)
    ).alias(c)
    for c in population_df.columns
]).show()

# COMMAND ----------

import json

POPULATION_PATH = "/Volumes/rearc_catalog/bronze/raw_data/population/population.json"

with open(POPULATION_PATH, "r", encoding="utf-8") as f:
    population_json = json.load(f)

print("Population JSON loaded successfully")
print("Top-level keys:", list(population_json.keys()))

# COMMAND ----------

print(population_json["data"][0])

print("\nField names:")
print(list(population_json["data"][0].keys()))

# COMMAND ----------

POPULATION_PATH = (
    "/Volumes/rearc_catalog/bronze/raw_data/population/population.json"
)

population_source = spark.read.json(POPULATION_PATH)

population_source.printSchema()

display(population_source.limit(5))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM rearc_catalog.bronze.bronze_population;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     series_id,
# MAGIC     year,
# MAGIC     period,
# MAGIC     COUNT(*) AS record_count
# MAGIC FROM rearc_catalog.silver.silver_bls
# MAGIC GROUP BY series_id, year, period
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE rearc_catalog.gold.gold_population_statistics_sql AS
# MAGIC SELECT
# MAGIC     COUNT(*) AS year_count,
# MAGIC     AVG(Population) AS mean_population,
# MAGIC     STDDEV_SAMP(Population) AS stddev_population,
# MAGIC     MIN(Year) AS first_year,
# MAGIC     MAX(Year) AS last_year
# MAGIC FROM rearc_catalog.silver.silver_population
# MAGIC WHERE Nation = 'United States'
# MAGIC   AND Year BETWEEN 2013 AND 2018;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE rearc_catalog.gold.gold_best_productivity_year_sql AS
# MAGIC WITH annual_productivity AS (
# MAGIC     SELECT
# MAGIC         series_id,
# MAGIC         year,
# MAGIC         SUM(value) AS annual_productivity_total,
# MAGIC         COUNT(*) AS quarter_count
# MAGIC     FROM rearc_catalog.silver.silver_bls
# MAGIC     WHERE period IN ('Q01', 'Q02', 'Q03', 'Q04')
# MAGIC     GROUP BY series_id, year
# MAGIC ),
# MAGIC ranked AS (
# MAGIC     SELECT *,
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY series_id
# MAGIC             ORDER BY annual_productivity_total DESC, year ASC
# MAGIC         ) AS year_rank
# MAGIC     FROM annual_productivity
# MAGIC )
# MAGIC SELECT
# MAGIC     r.series_id,
# MAGIC     s.series_title,
# MAGIC     r.year,
# MAGIC     r.annual_productivity_total,
# MAGIC     r.quarter_count,
# MAGIC     r.year_rank
# MAGIC FROM ranked r
# MAGIC LEFT JOIN rearc_catalog.silver.silver_bls_series s
# MAGIC     ON r.series_id = s.series_id
# MAGIC WHERE r.year_rank = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE rearc_catalog.gold.gold_productivity_population_trend_sql AS
# MAGIC SELECT
# MAGIC     b.series_id,
# MAGIC     b.year,
# MAGIC     b.period,
# MAGIC     b.value AS productivity_value,
# MAGIC     p.Population AS population
# MAGIC FROM rearc_catalog.silver.silver_bls b
# MAGIC LEFT JOIN rearc_catalog.silver.silver_population p
# MAGIC     ON b.year = p.Year
# MAGIC     AND p.Nation = 'United States'
# MAGIC WHERE b.series_id = 'PRS30006032'
# MAGIC   AND b.period IN ('Q01', 'Q02', 'Q03', 'Q04');

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'population_statistics_pyspark' AS table_name, COUNT(*) AS records
# MAGIC FROM rearc_catalog.gold.gold_population_statistics
# MAGIC UNION ALL
# MAGIC SELECT 'population_statistics_sql', COUNT(*)
# MAGIC FROM rearc_catalog.gold.gold_population_statistics_sql
# MAGIC UNION ALL
# MAGIC SELECT 'best_productivity_year_pyspark', COUNT(*)
# MAGIC FROM rearc_catalog.gold.gold_best_productivity_year
# MAGIC UNION ALL
# MAGIC SELECT 'best_productivity_year_sql', COUNT(*)
# MAGIC FROM rearc_catalog.gold.gold_best_productivity_year_sql
# MAGIC UNION ALL
# MAGIC SELECT 'productivity_trend_pyspark', COUNT(*)
# MAGIC FROM rearc_catalog.gold.gold_productivity_population_trend
# MAGIC UNION ALL
# MAGIC SELECT 'productivity_trend_sql', COUNT(*)
# MAGIC FROM rearc_catalog.gold.gold_productivity_population_trend_sql;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS mismatched_records
# MAGIC FROM (
# MAGIC     SELECT * FROM rearc_catalog.gold.gold_best_productivity_year
# MAGIC     EXCEPT
# MAGIC     SELECT * FROM rearc_catalog.gold.gold_best_productivity_year_sql
# MAGIC );