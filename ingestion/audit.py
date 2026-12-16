"""Operational audit logging for source ingestion."""

from datetime import datetime, timezone


def create_audit_record(
    run_id: str,
    source_system: str,
    source_url: str,
    ingestion_action: str,
    execution_status: str,
    start_time: datetime,
    file_name: str | None = None,
    http_status_code: int | None = None,
    bytes_downloaded: int = 0,
    content_hash: str | None = None,
    volume_path: str | None = None,
    retry_count: int = 0,
    error_message: str | None = None
) -> dict:
    """Prepare an audit record for a single resource."""

    return {
        "run_id": run_id,
        "source_system": source_system,
        "source_url": source_url,
        "file_name": file_name,
        "ingestion_action": ingestion_action,
        "execution_status": execution_status,
        "http_status_code": http_status_code,
        "bytes_downloaded": bytes_downloaded,
        "content_hash": content_hash,
        "volume_path": volume_path,
        "retry_count": retry_count,
        "error_message": error_message,
        "start_time": start_time,
        "end_time": datetime.now(timezone.utc)
    }



def write_audit(
    spark,
    audit_table: str,
    records: list
) -> None:
    """Append audit records to the Delta audit table."""

    if not records:
        return

    schema = spark.table(audit_table).schema

    audit_df = spark.createDataFrame(
        records,
        schema=schema
    )

    (
        audit_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(audit_table)
    )