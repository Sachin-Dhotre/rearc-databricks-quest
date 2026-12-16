from pyspark import pipelines as dp
from pyspark.sql import Window, functions as F

CATALOG = spark.conf.get("dataquest.catalog")


def active_snapshot(table_name, source_system):

    manifest = (
        spark.table(f"{CATALOG}.ops.ingestion_manifest")
        .filter(
            (F.col("source_system") == source_system) &
            (F.col("is_active") == True)
        )
        .select(
            F.col("file_name").alias("source_file"),
            "content_hash"
        )
    )

    return (
        spark.table(f"{CATALOG}.bronze.{table_name}")
        .join(
            manifest,
            ["source_file", "content_hash"],
            "left_semi"
        )
    )


@dp.temporary_view(name="series_snapshot")
def series_snapshot():

    series = active_snapshot("bls_series", "BLS")

    sector = active_snapshot("bls_sector", "BLS")
    measure = active_snapshot("bls_measure", "BLS")
    duration = active_snapshot("bls_duration", "BLS")
    workers = active_snapshot("bls_class", "BLS")
    seasonal = active_snapshot("bls_seasonal", "BLS")

    return (
        series.alias("s")
        .join(
            sector.alias("sec"),
            F.trim(F.col("s.sector_code")) ==
            F.trim(F.col("sec.sector_code")),
            "left"
        )
        .join(
            measure.alias("m"),
            F.trim(F.col("s.measure_code")) ==
            F.trim(F.col("m.measure_code")),
            "left"
        )
        .join(
            duration.alias("d"),
            F.trim(F.col("s.duration_code")) ==
            F.trim(F.col("d.duration_code")),
            "left"
        )
        .join(
            workers.alias("c"),
            F.trim(F.col("s.class_code")) ==
            F.trim(F.col("c.class_code")),
            "left"
        )
        .join(
            seasonal.alias("se"),
            F.trim(F.col("s.seasonal")) ==
            F.trim(F.col("se.seasonal_code")),
            "left"
        )
        .select(
            F.trim("s.series_id").alias("series_id"),
            F.trim("s.series_title").alias("series_title"),
            F.trim("s.sector_code").alias("sector_code"),
            F.trim("sec.sector_name").alias("sector_name"),
            F.trim("s.measure_code").alias("measure_code"),
            F.trim("m.measure_text").alias("measure_name"),
            F.trim("d.duration_text").alias("duration_name"),
            F.trim("c.class_text").alias("worker_class"),
            F.trim("se.seasonal_text").alias("seasonality"),
            F.expr("try_cast(s.base_year AS INT)").alias("base_year"),
            F.col("s.begin_year").cast("int").alias("begin_year"),
            F.col("s.end_year").cast("int").alias("end_year")
        )
    )


@dp.temporary_view(name="validated_series_snapshot")
@dp.expect_or_fail("snapshot_not_empty", "row_count > 0")
@dp.expect_or_fail("unique_series", "row_count = unique_count")
def validated_series_snapshot():

    df = spark.table("series_snapshot")

    stats = df.agg(
        F.count("*").alias("row_count"),
        F.countDistinct("series_id").alias("unique_count")
    )

    return stats


@dp.temporary_view(name="series_cdc_source")
def series_cdc_source():
    return (
        spark.table("validated_series_snapshot")
        .join(
            spark.table("series_snapshot"),
            F.lit(True),
            "left"
        )
        .drop("row_count", "unique_count")
    )


dp.create_streaming_table(
    name=f"{CATALOG}.silver.dim_series",
    comment="Current BLS series definitions enriched with reference data"
)


dp.create_auto_cdc_from_snapshot_flow(
    target=f"{CATALOG}.silver.dim_series",
    source="series_cdc_source",
    keys=["series_id"],
    stored_as_scd_type=1
)


@dp.materialized_view(
    name=f"{CATALOG}.silver.dim_period",
    comment="BLS reporting periods and quarter classification"
)
@dp.expect_or_fail("valid_period", "period IS NOT NULL")
def dim_period():
    return (
        active_snapshot("bls_period", "BLS")
        .select(
            F.trim("period").alias("period"),
            F.trim("period_abbr").alias("period_abbr"),
            F.trim("period_name").alias("period_name")
        )
        .withColumn(
            "is_quarterly",
            F.col("period").isin("Q01", "Q02", "Q03", "Q04")
        )
    )


@dp.materialized_view(
    name=f"{CATALOG}.silver.dim_footnote",
    comment="BLS footnote codes and their business descriptions"
)
@dp.expect_or_fail(
    "valid_footnote",
    "footnote_code IS NOT NULL"
)
def dim_footnote():
    return (
        active_snapshot("bls_footnote", "BLS")
        .select(
            F.trim("footnote_code").alias("footnote_code"),
            F.trim("footnote_text").alias("footnote_text")
        )
    )


@dp.temporary_view(name="checked_bls_observations")
@dp.expect_all_or_fail({
    "unique_observation": "key_count = 1",
    "known_series": "matched_series IS NOT NULL",
    "known_period": "matched_period IS NOT NULL"
})
def checked_bls_observations():
    # Left joins preserve unknown codes so expectations can reject them.
    series = spark.table(f"{CATALOG}.silver.dim_series").select(
        F.col("series_id").alias("matched_series")
    )
    periods = spark.table(f"{CATALOG}.silver.dim_period").select(
        F.col("period").alias("matched_period")
    )
    key = Window.partitionBy("series_id", "year", "period")
    return (
        active_snapshot("bls_observations", "BLS")
        .select(
            F.trim("series_id").alias("series_id"),
            F.expr("try_cast(year AS INT)").alias("year"),
            F.trim("period").alias("period"),
            F.expr(
                "try_cast(value AS DECIMAL(18,6))"
            ).alias("value"),
            F.trim("footnote_codes").alias("footnote_codes"),
            "source_file",
            "content_hash",
            "ingestion_timestamp"
        )
        .join(series, F.col("series_id") == F.col("matched_series"), "left")
        .join(periods, F.col("period") == F.col("matched_period"), "left")
        .withColumn("key_count", F.count("*").over(key))
    )


@dp.materialized_view(
    name=f"{CATALOG}.silver.fact_bls_observations",
    comment="Cleaned BLS productivity observations by series, year and period"
)
@dp.expect_all_or_fail({
    "valid_series_id": "series_id IS NOT NULL AND series_id <> ''",
    "valid_year": "year IS NOT NULL AND year >= 1900",
    "valid_period": "period IN ('Q01','Q02','Q03','Q04','Q05')",
    "valid_value": "value IS NOT NULL"
})
def fact_bls_observations():
    return spark.table("checked_bls_observations").drop(
        "matched_series", "matched_period", "key_count"
    )


@dp.temporary_view(name="checked_population")
@dp.expect_or_fail("unique_nation_year", "key_count = 1")
def checked_population():
    key = Window.partitionBy("nation_id", "year")
    return (
        active_snapshot("population", "DATAUSA")
        .select(
            F.trim("nation_id").alias("nation_id"),
            F.trim("nation").alias("nation"),
            F.expr("try_cast(year AS INT)").alias("year"),
            F.expr("""
                CASE
                    WHEN try_cast(population AS DECIMAL(38,10))
                         = floor(try_cast(population AS DECIMAL(38,10)))
                    THEN try_cast(
                        try_cast(population AS DECIMAL(38,10))
                        AS BIGINT
                    )
                END
            """).alias("population"),
            "source_file",
            "content_hash",
            "ingestion_timestamp"
        )
        .withColumn("key_count", F.count("*").over(key))
    )


@dp.materialized_view(
    name=f"{CATALOG}.silver.fact_population",
    comment="Annual population estimates by nation and year from Data USA"
)
@dp.expect_all_or_fail({
    "valid_nation_id": "nation_id IS NOT NULL AND nation_id <> ''",
    "valid_nation": "nation IS NOT NULL AND nation <> ''",
    "valid_year": "year IS NOT NULL AND year >= 1900",
    "valid_population": "population IS NOT NULL AND population > 0"
})
def fact_population():
    return spark.table("checked_population").drop("key_count")
