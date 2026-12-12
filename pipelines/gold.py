from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ============================================================
# GOLD 1: US POPULATION STATISTICS (2013-2018)
# ============================================================

@dp.table(
    name="gold_population_statistics",
    comment="Mean and sample standard deviation of US population from 2013 to 2018."
)
def gold_population_statistics():

    population_df = spark.read.table(
        "rearc_catalog.silver.silver_population"
    )

    result = (
        population_df
        .filter(
            (F.col("Nation") == "United States") &
            (F.col("Year").between(2013, 2018))
        )
        .agg(
            F.count("*").alias("year_count"),
            F.avg("Population").alias("mean_population"),
            F.stddev_samp("Population").alias("stddev_population"),
            F.min("Year").alias("first_year"),
            F.max("Year").alias("last_year")
        )
    )

    return result


# ============================================================
# GOLD 2: BEST PRODUCTIVITY YEAR PER SERIES
# ============================================================

@dp.table(
    name="gold_best_productivity_year",
    comment="Best annual productivity year for each BLS series, calculated from quarterly observations."
)
def gold_best_productivity_year():

    bls_df = spark.read.table(
        "rearc_catalog.silver.silver_bls"
    )

    series_df = spark.read.table(
        "rearc_catalog.silver.silver_bls_series"
    )

    # Use quarterly records only.
    # Q05 is already an annual observation and must not be
    # mixed with the quarterly aggregation.
    annual_productivity = (
        bls_df
        .filter(
            F.col("period").isin("Q01", "Q02", "Q03", "Q04")
        )
        .groupBy("series_id", "year")
        .agg(
            F.sum("value").alias("annual_productivity_total"),
            F.count("*").alias("quarter_count")
        )
    )

    # Rank years separately for each series.
    ranking_window = (
        Window
        .partitionBy("series_id")
        .orderBy(
            F.col("annual_productivity_total").desc(),
            F.col("year").asc()
        )
    )

    ranked_df = (
        annual_productivity
        .withColumn(
            "year_rank",
            F.row_number().over(ranking_window)
        )
        .filter(F.col("year_rank") == 1)
    )

    result = (
        ranked_df
        .join(
            series_df.select("series_id", "series_title"),
            on="series_id",
            how="left"
        )
        .select(
            "series_id",
            "series_title",
            "year",
            "annual_productivity_total",
            "quarter_count",
            "year_rank"
        )
    )

    return result


# ============================================================
# GOLD 3: PRODUCTIVITY AND POPULATION TREND
# ============================================================

@dp.table(
    name="gold_productivity_population_trend",
    comment="Quarterly productivity trend for BLS series PRS30006032 with US population."
)
def gold_productivity_population_trend():

    bls_df = spark.read.table(
        "rearc_catalog.silver.silver_bls"
    )

    population_df = spark.read.table(
        "rearc_catalog.silver.silver_population"
    )

    # Select the required productivity series and quarters.
    productivity_df = (
        bls_df
        .filter(
            (F.col("series_id") == "PRS30006032") &
            (F.col("period").isin("Q01", "Q02", "Q03", "Q04"))
        )
        .select(
            "series_id",
            "year",
            "period",
            "value"
        )
    )

    # Population observations for the United States.
    population_by_year = (
        population_df
        .filter(F.col("Nation") == "United States")
        .select(
            "Year",
            "Population"
        )
    )

    # LEFT JOIN preserves productivity records even if
    # a population observation is unavailable for that year.
    result = (
        productivity_df.alias("p")
        .join(
            population_by_year.alias("pop"),
            F.col("p.year") == F.col("pop.Year"),
            "left"
        )
        .select(
            F.col("p.series_id"),
            F.col("p.year"),
            F.col("p.period"),
            F.col("p.value").alias("productivity_value"),
            F.col("pop.Population").alias("population")
        )
    )

    return result
