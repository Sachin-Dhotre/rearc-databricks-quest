from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("dataquest.catalog")
VOLUME_PATH = f"/Volumes/{CATALOG}/raw/landing/bls/"

REFERENCES = {
    "sector": "sector_code sector_name display_level selectable sort_sequence",
    "measure": "measure_code measure_text display_level selectable sort_sequence",
    "duration": "duration_code duration_text display_level selectable sort_sequence",
    "class": "class_code class_text display_level selectable sort_sequence",
    "seasonal": "Seasonal_code Seasonal_text",
    "period": "period period_abbr period_name",
    "footnote": "footnote_code footnote_text"
}


def register_reference(name, columns):
    fields = columns.split()
    schema = ", ".join(f"{c} STRING" for c in fields)
    key = fields[0].lower()

    @dp.table(
        name=f"{CATALOG}.bronze.bls_{name}",
        comment=f"BLS {name} reference data with source lineage"
    )
    @dp.expect_all_or_fail({
        "valid_key": f"{key} IS NOT NULL AND trim({key}) <> ''",
        "valid_schema": "_rescued_data IS NULL",
        "valid_hash": "content_hash RLIKE '^[a-f0-9]{64}$'"
    })
    def reference_table():
        return (
            spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("sep", "\t")
            .option("pathGlobFilter", f"pr.{name}")
            .option("cloudFiles.schemaEvolutionMode", "rescue")
            .option("rescuedDataColumn", "_rescued_data")
            .schema(schema)
            .load(VOLUME_PATH)
            .select(
                *[F.col(c).alias(c.lower()) for c in fields],
                F.col("_rescued_data"),
                F.col("_metadata.file_name").alias("source_file"),
                F.regexp_extract(
                    F.col("_metadata.file_path"),
                    r"/([a-f0-9]{64})/",
                    1
                ).alias("content_hash"),
                F.current_timestamp().alias("ingestion_timestamp")
            )
        )


for name, columns in REFERENCES.items():
    register_reference(name, columns)