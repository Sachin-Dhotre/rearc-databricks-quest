"""Ingest US population data from the Data USA API."""

from datetime import datetime, timezone
from pathlib import Path

from config import POPULATION_API_URL, POPULATION_PARAMS
from http_client import fetch_resource
from storage import calculate_checksum, write_raw_file
from audit import create_audit_record


def ingest_population(session, manifest, volume_path, run_id):

    start_time = datetime.now(timezone.utc)

    # Fetch population data
    response = fetch_resource(
        session,
        POPULATION_API_URL,
        params=POPULATION_PARAMS
    )

    payload = response.json()

    # Validate completeness
    if not payload["data"] or len(payload["data"]) != payload["page"]["total"]:
        raise ValueError("Incomplete population data")

    content = response.content
    checksum = calculate_checksum(content)
    existing = manifest.get(response.url)

    # Skip unchanged content
    if (existing
        and existing["content_hash"] == checksum
        and Path(existing["volume_path"]).is_file()):

        action = "UNCHANGED"
        status = "SKIPPED"
        path = existing["volume_path"]

    else:
        action = "UPDATED" if existing else "NEW"
        status = "SUCCESS"

        path, _ = write_raw_file(
            volume_path, "DATAUSA", "population.json", content
        )

    now = datetime.now(timezone.utc)

    manifest_record = {
        "source_system": "DATAUSA",
        "source_url": response.url,
        "file_name": "population.json",
        "file_size_bytes": len(content),
        "last_modified": response.headers.get("Last-Modified"),
        "etag": response.headers.get("ETag"),
        "content_hash": checksum,
        "volume_path": path,
        "is_active": True,
        "first_ingested_at": existing["first_ingested_at"] if existing else now,
        "last_ingested_at": now if status == "SUCCESS" else existing["last_ingested_at"],
        "last_checked_at": now,
        "run_id": run_id
    }

    audit_record = create_audit_record(
        run_id=run_id,
        source_system="DATAUSA",
        source_url=response.url,
        file_name="population.json",
        ingestion_action=action,
        execution_status=status,
        start_time=start_time,
        http_status_code=response.status_code,
        bytes_downloaded=len(content),
        content_hash=checksum,
        volume_path=path,
        retry_count=len(response.raw.retries.history)
    )

    return manifest_record, audit_record