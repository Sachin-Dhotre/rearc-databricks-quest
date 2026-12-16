from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("dataquest.catalog")

VOLUME_PATH = f"/Volumes/{CATALOG}/raw/landing"


@dp.table(
    name=f"{CATALOG}.bronze.bls_observations",
    comment="Historical BLS observations with source file lineage"
)
@dp.expect_all_or_fail({
    "valid_series_id": "series_id IS NOT NULL AND trim(series_id) <> ''",
    "valid_year": "year IS NOT NULL AND trim(year) <> ''",
    "valid_period": "period IS NOT NULL AND trim(period) <> ''"
})
def bls_observations():

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("sep", "\t")
        .option("pathGlobFilter", "pr.data.1.AllData")
        .schema("""
            series_id STRING,
            year STRING,
            period STRING,
            value STRING,
            footnote_codes STRING
        """)
        .load(f"{VOLUME_PATH}/bls/")
        .select(
            "*",
            F.col("_metadata.file_name").alias("source_file"),
            F.regexp_extract(
                F.col("_metadata.file_path"),
                r"/([a-f0-9]{64})/",
                1
            ).alias("content_hash"),
            F.current_timestamp().alias("ingestion_timestamp")
        )
    )



@dp.table(
    name=f"{CATALOG}.bronze.bls_series",
    comment="BLS series definitions, measurement metadata and historical coverage"
)
@dp.expect_all_or_fail({
    "valid_series_id": "series_id IS NOT NULL AND trim(series_id) <> ''",
    "valid_sector_code": "sector_code IS NOT NULL",
    "valid_measure_code": "measure_code IS NOT NULL"
})
def bls_series():

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("sep", "\t")
        .option("pathGlobFilter", "pr.series")
        .schema("""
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
        """)
        .load(f"{VOLUME_PATH}/bls/")
        .select(
            "*",
            F.col("_metadata.file_name").alias("source_file"),
            F.regexp_extract(
                F.col("_metadata.file_path"),
                r"/([a-f0-9]{64})/",
                1
            ).alias("content_hash"),
            F.current_timestamp().alias("ingestion_timestamp")
        )
    )




@dp.table(
    name=f"{CATALOG}.bronze.population",
    comment="US annual population observations from Data USA API"
)
@dp.expect_all_or_fail({
    "valid_nation_id": "nation_id IS NOT NULL",
    "valid_year": "year IS NOT NULL",
    "valid_population": "population IS NOT NULL"
})
def population():

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")
        .option("pathGlobFilter", "population.json")
        .schema("""
            data ARRAY<STRUCT<
                `Nation ID`: STRING,
                Nation: STRING,
                Year: STRING,
                Population: STRING
            >>
        """)
        .load(f"{VOLUME_PATH}/datausa/")
        .select(
            F.explode_outer("data").alias("record"),
            F.col("_metadata.file_name").alias("source_file"),
            F.regexp_extract(
                F.col("_metadata.file_path"),
                r"/([a-f0-9]{64})/",
                1
            ).alias("content_hash"),
            F.current_timestamp().alias("ingestion_timestamp")
        )
        .select(
            F.col("record.`Nation ID`").alias("nation_id"),
            F.col("record.Nation").alias("nation"),
            F.col("record.Year").alias("year"),
            F.col("record.Population").alias("population"),
            "source_file",
            "content_hash",
            "ingestion_timestamp"
        )
    )