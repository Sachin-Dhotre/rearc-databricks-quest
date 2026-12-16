"""Manage ingestion manifest state and source reconciliation."""

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from datetime import datetime, timezone


def load_manifest(
    spark,
    manifest_table: str,
    source_system: str
) -> dict:
    """
    Retrieve manifest records for a source system.
    Return a dictionary indexed by source URL.
    """

    manifest_df = (
        spark.read.table(manifest_table)
        .filter(F.col("source_system") == source_system)
    )

    manifest = {}

    for row in manifest_df.collect():
        record = row.asDict()
        url = record["source_url"]

        if url in manifest:
            raise ValueError(
                f"Duplicate manifest entry detected: {url}"
            )

        manifest[url] = record

    return manifest


def upsert_manifest(spark, manifest_table: str, records: list):
    """
    Insert new resources and update existing manifest records.
    Preserve original ingestion timestamps.
    """

    if not records:
        return

    target = DeltaTable.forName(spark, manifest_table)

    schema = spark.table(manifest_table).schema

    source_df = spark.createDataFrame(records, schema=schema)

    (
        target.alias("t")
        .merge(
            source_df.alias("s"),
            """
            t.source_system = s.source_system
            AND t.source_url = s.source_url
            """
        )
        .whenMatchedUpdate(
            set={
                "file_name": "s.file_name",
                "file_size_bytes": "s.file_size_bytes",
                "last_modified": "s.last_modified",
                "etag": "s.etag",
                "content_hash": "s.content_hash",
                "volume_path": "s.volume_path",
                "is_active": "s.is_active",
                "last_ingested_at": """
                    CASE
                        WHEN t.content_hash <> s.content_hash
                        THEN s.last_ingested_at
                        ELSE t.last_ingested_at
                    END
                """,
                "last_checked_at": "s.last_checked_at",
                "run_id": "s.run_id"
            }
        )
        .whenNotMatchedInsertAll()
        .execute()
    )



def mark_removed_files(
    manifest: dict,
    discovered_urls: set,
    run_id: str,
    discovery_complete: bool
) -> list:
    """Prepare inactive manifest records for removed resources."""

    if not discovery_complete or not discovered_urls:
        raise ValueError(
            "Source discovery incomplete or empty. "
            "Removal reconciliation aborted."
        )

    removed_records = []

    for url, record in manifest.items():

        if record["is_active"] and url not in discovered_urls:

            updated_record = record.copy()

            updated_record.update({
                "is_active": False,
                "last_checked_at": datetime.now(timezone.utc),
                "run_id": run_id
            })

            removed_records.append(updated_record)

    return removed_records