from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


CATALOG = spark.conf.get(
    "rearc.catalog", "rearc_productivity"
)

ROOT = f"/Volumes/{CATALOG}/bronze/raw_files/current"

OBSERVATION_SCHEMA = """
    series_id STRING,
    year STRING,
    period STRING,
    value STRING,
    footnote_codes STRING
"""

SERIES_SCHEMA = """
    series_id STRING,
    sector_code STRING,
    class_code STRING,
    measure_code STRING,
    duration_code STRING,
    seasonal STRING,
    base_year STRING,
    footnote_codes STRING,
    series_title STRING,
    begin_year STRING,
    begin_period STRING,
    end_year STRING,
    end_period STRING
"""


def table_name(layer, name):
    return f"{CATALOG}.{layer}.{name}"


def read_tsv(path, schema):
    df = (
        spark.read
        .schema(schema)
        .option("header", True)
        .option("sep", "\t")
        .option("mode", "FAILFAST")
        .option("enforceSchema", True)
        .option("quote", "")
        .csv(path)
    )

    return df.select(
        *[F.trim(F.col(c)).alias(c) for c in df.columns],
        F.col("_metadata.file_path").alias("source_file"),
    )


# ======================================================
# BRONZE
# ======================================================

@dp.materialized_view(
    name=table_name("bronze", "bls_observations"),
    comment="Authoritative BLS historical observations",
)
@dp.expect_all_or_fail({
    "series_id_present":
        "series_id IS NOT NULL AND length(series_id) > 0",
    "year_present": "year IS NOT NULL",
    "period_present": "period IS NOT NULL",
    "value_present": "value IS NOT NULL",
})
def bronze_bls_observations():
    return read_tsv(
        f"{ROOT}/bls/pr.data.1.AllData",
        OBSERVATION_SCHEMA,
    )


@dp.materialized_view(
    name=table_name("bronze", "bls_series"),
    comment="BLS series metadata and human-readable titles",
)
@dp.expect_all_or_fail({
    "series_id_present":
        "series_id IS NOT NULL AND length(series_id) > 0",
    "title_present":
        "series_title IS NOT NULL AND length(series_title) > 0",
})
def bronze_bls_series():
    return read_tsv(
        f"{ROOT}/bls/pr.series",
        SERIES_SCHEMA,
    )


@dp.materialized_view(
    name=table_name("bronze", "us_population"),
    comment="Source-aligned population API records",
)
@dp.expect_all_or_fail({
    "nation_present": "nation_id IS NOT NULL",
    "year_present": "year IS NOT NULL",
    "population_present": "population_raw IS NOT NULL",
})
def bronze_us_population():
    schema = """
        data ARRAY<STRUCT<
            `Nation ID`: STRING,
            Nation: STRING,
            Year: BIGINT,
            Population: DECIMAL(24,6)
        >>
    """

    return (
        spark.read
        .schema(schema)
        .option("multiLine", True)
        .option("mode", "FAILFAST")
        .json(f"{ROOT}/datausa/population.json")
        .select(
            F.explode_outer("data").alias("record"),
            F.col("_metadata.file_path").alias("source_file"),
        )
        .select(
            F.col("record.`Nation ID`").alias("nation_id"),
            F.col("record.Nation").alias("nation"),
            F.col("record.Year").alias("year"),
            F.col("record.Population").alias("population_raw"),
            "source_file",
        )
    )


# ======================================================
# SILVER
# ======================================================

@dp.materialized_view(
    name=table_name("silver", "bls_observations"),
    comment="Typed, deduplicated BLS observations",
)
@dp.expect_all_or_fail({
    "valid_series_id":
        "series_id RLIKE '^PR[A-Z0-9]+$'",
    "valid_year": "year BETWEEN 1900 AND 2100",
    "valid_period":
        "period IN ('Q01','Q02','Q03','Q04','Q05')",
    "numeric_value": "value IS NOT NULL",
    "no_conflicting_duplicates": "record_versions = 1",
})
def silver_bls_observations():
    source = spark.read.table(
        table_name("bronze", "bls_observations")
    )

    typed = source.select(
        "series_id",
        F.expr("try_cast(year AS INT)").alias("year"),
        "period",
        F.expr(
            "try_cast(value AS DECIMAL(24,6))"
        ).alias("value"),
        "footnote_codes",
    )

    return (
        typed.groupBy("series_id", "year", "period")
        .agg(
            F.min("value").alias("value"),
            F.min("footnote_codes").alias("footnote_codes"),
            F.countDistinct(
                F.struct("value", "footnote_codes")
            ).alias("record_versions"),
        )
    )


@dp.materialized_view(
    name=table_name("silver", "bls_series"),
    comment="Validated unique series descriptions",
)
@dp.expect_all_or_fail({
    "series_key": "series_id IS NOT NULL",
    "series_title": "series_title IS NOT NULL",
    "unique_definition": "record_versions = 1",
})
def silver_bls_series():
    return (
        spark.read.table(
            table_name("bronze", "bls_series")
        )
        .groupBy("series_id")
        .agg(
            F.min("series_title").alias("series_title"),
            F.min("sector_code").alias("sector_code"),
            F.min("measure_code").alias("measure_code"),
            F.min("duration_code").alias("duration_code"),
            F.countDistinct(
                F.struct(
                    "series_title",
                    "sector_code",
                    "measure_code",
                    "duration_code",
                    "class_code",
                    "seasonal",
                    "base_year",
                )
            ).alias("record_versions"),
        )
    )


@dp.materialized_view(
    name=table_name("silver", "us_population"),
    comment="One validated US population record per year",
)
@dp.expect_all_or_fail({
    "valid_nation": "nation_id = '01000US'",
    "valid_year": "year BETWEEN 1900 AND 2100",
    "positive_population": "population > 0",
    "whole_population": "population IS NOT NULL",
    "unique_population": "record_versions = 1",
})
def silver_us_population():
    source = spark.read.table(
        table_name("bronze", "us_population")
    )

    typed = source.select(
        "nation_id",
        "nation",
        F.col("year").cast("int").alias("year"),
        F.when(
            F.col("population_raw") ==
            F.floor("population_raw"),
            F.col("population_raw").cast("long"),
        ).alias("population"),
    )

    return (
        typed.groupBy("nation_id", "year")
        .agg(
            F.min("nation").alias("nation"),
            F.min("population").alias("population"),
            F.countDistinct(
                F.struct("nation", "population")
            ).alias("record_versions"),
        )
    )


# ======================================================
# GOLD - QUESTION 1
# ======================================================

@dp.materialized_view(
    name=table_name("gold", "population_statistics"),
    comment="US population statistics for 2013-2018",
)
@dp.expect_or_fail(
    "all_six_years_available", "year_count = 6"
)
def gold_population_statistics():
    return (
        spark.read.table(
            table_name("silver", "us_population")
        )
        .filter(F.col("year").between(2013, 2018))
        .agg(
            F.count("*").alias("year_count"),
            F.round(
                F.avg("population"), 3
            ).alias("mean_population"),
            F.round(
                F.stddev_pop("population"), 3
            ).alias("stddev_population"),
            F.round(
                F.stddev_samp("population"), 3
            ).alias("stddev_sample"),
        )
        .withColumn("start_year", F.lit(2013))
        .withColumn("end_year", F.lit(2018))
        .select(
            "start_year",
            "end_year",
            "year_count",
            "mean_population",
            "stddev_population",
            "stddev_sample",
        )
    )


# ======================================================
# GOLD - QUESTION 2
# ======================================================

@dp.materialized_view(
    name=table_name("gold", "bls_best_year"),
    comment="Best quarterly aggregate year per BLS series",
)
@dp.expect_or_fail(
    "series_description_available",
    "series_title IS NOT NULL",
)
def gold_bls_best_year():
    observations = spark.read.table(
        table_name("silver", "bls_observations")
    )

    series = spark.read.table(
        table_name("silver", "bls_series")
    )

    annual_totals = (
        observations
        .filter(
            F.col("period").isin(
                "Q01", "Q02", "Q03", "Q04"
            )
        )
        .groupBy("series_id", "year")
        .agg(
            F.sum("value").alias("total_value"),
            F.countDistinct("period").alias("quarter_count"),
        )
    )

    ranking = Window.partitionBy("series_id").orderBy(
        F.col("total_value").desc(),
        F.col("year").asc(),
    )

    winners = (
        annual_totals
        .withColumn("rn", F.row_number().over(ranking))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .withColumnRenamed("year", "best_year")
    )

    all_series = observations.select("series_id").distinct()

    return (
        all_series
        .join(
            series.select("series_id", "series_title"),
            "series_id",
            "left",
        )
        .join(winners, "series_id", "left")
        .withColumn(
            "quarter_count",
            F.coalesce("quarter_count", F.lit(0)),
        )
        .withColumn(
            "result_status",
            F.when(
                F.col("best_year").isNull(),
                F.lit("NO_QUARTERLY_DATA"),
            ).otherwise(F.lit("AVAILABLE")),
        )
        .select(
            "series_id",
            "series_title",
            "best_year",
            "total_value",
            "quarter_count",
            "result_status",
        )
    )


# ======================================================
# GOLD - QUESTION 3
# ======================================================

@dp.materialized_view(
    name=table_name(
        "gold", "manufacturing_hours_population"
    ),
    comment="Manufacturing hours Q1 values and US population",
)
def gold_manufacturing_hours_population():
    observations = spark.read.table(
        table_name("silver", "bls_observations")
    )

    population = spark.read.table(
        table_name("silver", "us_population")
    )

    return (
        observations
        .filter(
            (F.col("series_id") == "PRS30006032")
            & (F.col("period") == "Q01")
        )
        .join(
            population.select("year", "population"),
            "year",
            "left",
        )
        .select(
            "series_id",
            "year",
            "period",
            "value",
            "population",
        )
    )
