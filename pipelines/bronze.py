from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

# --------------------------------------------------
# 1. Define the raw BLS source location
# --------------------------------------------------

BLS_DATA_PATH = (
    "/Volumes/rearc_catalog/bronze/raw_data/bls/"
    "pr.data.1.AllData"
)

# --------------------------------------------------
# 2. Define an explicit source schema
# --------------------------------------------------

bls_schema = StructType([
    StructField("series_id", StringType(), True),
    StructField("year", StringType(), True),
    StructField("period", StringType(), True),
    StructField("value", StringType(), True),
    StructField("footnote_codes", StringType(), True)
])

# --------------------------------------------------
# 3. Define data quality expectations
# --------------------------------------------------

@dp.expect_or_drop(
    "valid_series_id",
    "series_id IS NOT NULL AND TRIM(series_id) <> ''"
)
@dp.expect_or_drop(
    "valid_year",
    "year IS NOT NULL AND TRIM(year) <> ''"
)
@dp.expect_or_drop(
    "valid_period",
    "period IS NOT NULL AND TRIM(period) <> ''"
)

# --------------------------------------------------
# 4. Create Bronze BLS table
# --------------------------------------------------

@dp.table(
    name="bronze_bls",
    comment="Raw BLS historical productivity observations"
)
def bronze_bls():

    df = (
        spark.read
        .schema(bls_schema)
        .option("header", True)
        .option("sep", "\t")
        .option("enforceSchema", True)
        .option("ignoreLeadingWhiteSpace", True)
        .option("ignoreTrailingWhiteSpace", True)
        .csv(BLS_DATA_PATH)
    )

    # Normalize string values
    for column_name in df.columns:
        df = df.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )

    # Add source lineage
    df = df.withColumn(
        "source_file",
        F.col("_metadata.file_path")
    )

    return df


# --------------------------------------------------
# BRONZE TABLE 2: BLS SERIES METADATA
# --------------------------------------------------

BLS_SERIES_PATH = (
    "/Volumes/rearc_catalog/bronze/raw_data/bls/pr.series"
)

series_schema = StructType([
    StructField("series_id", StringType(), True),
    StructField("sector_code", StringType(), True),
    StructField("class_code", StringType(), True),
    StructField("measure_code", StringType(), True),
    StructField("duration_code", StringType(), True),
    StructField("seasonal", StringType(), True),
    StructField("base_year", StringType(), True),
    StructField("footnote_codes", StringType(), True),
    StructField("series_title", StringType(), True),
    StructField("begin_year", StringType(), True),
    StructField("begin_period", StringType(), True),
    StructField("end_year", StringType(), True),
    StructField("end_period", StringType(), True)
])

@dp.expect_or_drop(
    "series_id_not_null",
    "series_id IS NOT NULL AND TRIM(series_id) <> ''"
)
@dp.expect_or_drop(
    "series_title_not_null",
    "series_title IS NOT NULL AND TRIM(series_title) <> ''"
)
@dp.table(
    name="bronze_bls_series",
    comment="Raw BLS productivity series metadata"
)
def bronze_bls_series():

    df = (
        spark.read
        .schema(series_schema)
        .option("header", True)
        .option("sep", "\t")
        .option("enforceSchema", True)
        .option("ignoreLeadingWhiteSpace", True)
        .option("ignoreTrailingWhiteSpace", True)
        .csv(BLS_SERIES_PATH)
    )

    # Trim all string values
    for column_name in df.columns:
        df = df.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )

    # Add source lineage
    df = df.withColumn(
        "source_file",
        F.col("_metadata.file_path")
    )

    return df


@dp.table(
    name="bronze_population",
    comment="Bronze population data ingested from the DataUSA API."
)
@dp.expect_or_drop(
    "valid_population_record",
    """
    Nation IS NOT NULL
    AND Nation_ID IS NOT NULL
    AND Population IS NOT NULL
    AND Year IS NOT NULL
    """
)
def bronze_population():

    population_path = (
        "/Volumes/rearc_catalog/bronze/raw_data/population/population.json"
    )

    df = (
        spark.read
        .option("multiLine", "true")
        .json(population_path)
    )

    df = df.selectExpr("explode(data) AS population_record")

    df = df.select(
        df.population_record["Nation"].alias("Nation"),
        df.population_record["Nation ID"].alias("Nation_ID"),
        df.population_record["Population"].alias("Population"),
        df.population_record["Year"].alias("Year")
    )

    df = df.withColumn(
        "source_file",
        F.lit(population_path)
    )

    return df
