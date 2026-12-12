from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="silver_bls",
    comment="Cleaned and standardized BLS productivity data."
)
@dp.expect_or_drop(
    "valid_bls_record",
    """
    series_id IS NOT NULL
    AND year IS NOT NULL
    AND period IS NOT NULL
    AND value IS NOT NULL
    """
)
def silver_bls():

    df = spark.read.table("rearc_catalog.bronze.bronze_bls")

    df = (
        df
        .withColumn("series_id", F.trim(F.col("series_id")))
        .withColumn("year", F.col("year").cast("integer"))
        .withColumn("period", F.trim(F.col("period")))
        .withColumn(
            "value",
            F.regexp_replace(F.trim(F.col("value")), ",", "").cast("double")
        )
        .withColumn(
            "footnote_codes",
            F.trim(F.col("footnote_codes"))
        )
    )

    df = df.filter(
        (F.col("year") > 0) &
        F.col("period").rlike("^Q0[1-5]$")
    )

    df = df.withColumn(
        "period_type",
        F.when(F.col("period") == "Q05", "ANNUAL")
         .otherwise("QUARTERLY")
    )

    return df


@dp.table(
    name="silver_bls_series",
    comment="Cleaned BLS productivity series metadata."
)
@dp.expect_or_drop(
    "valid_series_metadata",
    """
    series_id IS NOT NULL
    AND series_title IS NOT NULL
    AND TRIM(series_title) != ''
    """
)
def silver_bls_series():

    df = spark.read.table(
        "rearc_catalog.bronze.bronze_bls_series"
    )

    # Clean string columns
    for column_name in df.columns:
        if column_name != "source_file":
            df = df.withColumn(
                column_name,
                F.trim(F.col(column_name))
            )

    # Convert year fields to integers
    df = (
        df
        .withColumn("begin_year", F.col("begin_year").cast("integer"))
        .withColumn("end_year", F.col("end_year").cast("integer"))
    )

    return df


@dp.table(
    name="silver_population",
    comment="Cleaned and standardized population data from DataUSA."
)
@dp.expect_or_drop(
    "valid_population",
    """
    Nation IS NOT NULL
    AND Nation_ID IS NOT NULL
    AND Population IS NOT NULL
    AND Year IS NOT NULL
    AND Population >= 0
    """
)
def silver_population():

    df = spark.read.table(
        "rearc_catalog.bronze.bronze_population"
    )

    df = (
        df
        .withColumn("Nation", F.trim(F.col("Nation")))
        .withColumn("Nation_ID", F.trim(F.col("Nation_ID")))
        .withColumn("Population", F.col("Population").cast("double"))
        .withColumn("Year", F.col("Year").cast("integer"))
    )

    df = df.filter(
        (F.col("Year") > 0) &
        (F.col("Population") >= 0)
    )

    return df
