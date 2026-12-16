"""Dynamic discovery and incremental ingestion of BLS resources."""

from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup
from requests.exceptions import HTTPError

from config import BLS_BASE_URL
from http_client import fetch_resource
from storage import calculate_checksum, write_raw_file
from audit import create_audit_record
from manifest import mark_removed_files


# ------------------------------------------------------------------
# 1. Discover BLS files dynamically
# ------------------------------------------------------------------

def discover_bls_files(session) -> dict:
    """Discover files available in the BLS source directory."""

    response = fetch_resource(session, BLS_BASE_URL)

    if response.status_code != 200:
        raise RuntimeError("Unable to retrieve BLS directory.")

    soup = BeautifulSoup(response.text, "html.parser")

    base = urlparse(BLS_BASE_URL)
    discovered_files = {}

    for link in soup.find_all("a", href=True):

        file_url = urljoin(BLS_BASE_URL, link["href"])
        parsed = urlparse(file_url)

        # Restrict discovery to the configured source
        if (parsed.scheme, parsed.netloc) != (base.scheme, base.netloc):
            continue

        # Exclude parent directories and unrelated paths
        if not parsed.path.startswith(base.path):
            continue

        file_name = parsed.path[len(base.path):]

        # Include direct file links only
        if not file_name or "/" in file_name:
            continue

        if parsed.query or parsed.fragment:
            continue

        discovered_files[file_url] = file_name

    if not discovered_files:
        raise RuntimeError(
            "No BLS files discovered. Check source availability."
        )

    return discovered_files


# ------------------------------------------------------------------
# 2. Process an individual BLS file
# ------------------------------------------------------------------

def ingest_bls_file(
    session,
    url: str,
    file_name: str,
    existing: dict | None,
    volume_path: str,
    run_id: str
) -> tuple[dict, dict]:
    """Ingest one resource and prepare manifest and audit records."""

    start_time = datetime.now(timezone.utc)

    # Use conditional requests only when the raw file exists
    last_modified = None

    if (
        existing
        and existing["is_active"]
        and Path(existing["volume_path"]).is_file()
    ):
        last_modified = existing["last_modified"]

    response = fetch_resource(
        session=session,
        url=url,
        last_modified=last_modified
    )

    retry_count = len(response.raw.retries.history)
    now = datetime.now(timezone.utc)

    # Scenario 1: Source file unchanged
    if response.status_code == 304:

        if not existing or not last_modified:
            raise ValueError("Unexpected HTTP 304 response.")

        manifest_record = existing.copy()

        manifest_record.update({
            "last_checked_at": now,
            "run_id": run_id
        })

        action = "UNCHANGED"
        status = "SKIPPED"

    # Scenario 2: Source returned file content
    elif response.status_code == 200:

        content = response.content
        content_hash = calculate_checksum(content)

        # Determine ingestion action
        if not existing:
            action = "NEW"

        elif not existing["is_active"]:
            action = "REAPPEARED"

        elif existing["content_hash"] != content_hash:
            action = "UPDATED"

        elif not Path(existing["volume_path"]).is_file():
            action = "RESTORED"

        else:
            action = "UNCHANGED"

        # Avoid writing identical content
        if action == "UNCHANGED":

            file_path = existing["volume_path"]
            status = "SKIPPED"

        else:

            file_path, content_hash = write_raw_file(
                volume_path,
                "BLS",
                file_name,
                content
            )

            status = "SUCCESS"

        # Prepare manifest record
        manifest_record = {
            "source_system": "BLS",
            "source_url": url,
            "file_name": file_name,
            "file_size_bytes": len(content),
            "last_modified": response.headers.get("Last-Modified"),
            "etag": response.headers.get("ETag"),
            "content_hash": content_hash,
            "volume_path": file_path,
            "is_active": True,
            "first_ingested_at": (
                existing["first_ingested_at"]
                if existing else now
            ),
            "last_ingested_at": (
                existing["last_ingested_at"]
                if action == "UNCHANGED" else now
            ),
            "last_checked_at": now,
            "run_id": run_id
        }

    else:
        raise ValueError(
            f"Unexpected HTTP status: {response.status_code}"
        )

    # Prepare audit record
    audit_record = create_audit_record(
        run_id=run_id,
        source_system="BLS",
        source_url=url,
        file_name=file_name,
        ingestion_action=action,
        execution_status=status,
        start_time=start_time,
        http_status_code=response.status_code,
        bytes_downloaded=len(response.content),
        content_hash=manifest_record["content_hash"],
        volume_path=manifest_record["volume_path"],
        retry_count=retry_count
    )

    return manifest_record, audit_record


# ------------------------------------------------------------------
# 3. Process all discovered BLS files
# ------------------------------------------------------------------

def ingest_bls_files(
    session,
    discovered_files: dict,
    manifest: dict,
    volume_path: str,
    run_id: str
) -> tuple[list, list]:
    """Process discovered resources and reconcile removed files."""

    manifest_records = []
    audit_records = []

    for url, file_name in discovered_files.items():

        start_time = datetime.now(timezone.utc)

        try:

            manifest_record, audit_record = ingest_bls_file(
                session=session,
                url=url,
                file_name=file_name,
                existing=manifest.get(url),
                volume_path=volume_path,
                run_id=run_id
            )

            manifest_records.append(manifest_record)
            audit_records.append(audit_record)

            print(
                f"{file_name} | "
                f"{audit_record['ingestion_action']} | "
                f"{audit_record['execution_status']}"
            )

        except Exception as error:

            http_status = getattr(
                getattr(error, "response", None),
                "status_code",
                None
            )

            audit_records.append(
                create_audit_record(
                    run_id=run_id,
                    source_system="BLS",
                    source_url=url,
                    file_name=file_name,
                    ingestion_action="CHECK",
                    execution_status="FAILED",
                    http_status_code=http_status,
                    start_time=start_time,
                    error_message=type(error).__name__
                )
            )

            print(
                f"{file_name} | FAILED | {type(error).__name__}"
            )

    # --------------------------------------------------------------
    # 4. Reconcile removed files
    # --------------------------------------------------------------

    has_failures = any(
        record["execution_status"] == "FAILED"
        for record in audit_records
    )

    if not has_failures and discovered_files:

        discovered_urls = set(discovered_files)
        confirmed_removals = []

        for url, record in manifest.items():

            # Ignore inactive files and currently available files
            if not record["is_active"] or url in discovered_urls:
                continue

            start_time = datetime.now(timezone.utc)

            try:

                # Independently verify suspected removal
                fetch_resource(session, url)

                # Resource still exists
                discovered_urls.add(url)

            except HTTPError as error:

                http_status = error.response.status_code

                if http_status in (404, 410):

                    confirmed_removals.append(
                        create_audit_record(
                            run_id=run_id,
                            source_system="BLS",
                            source_url=url,
                            file_name=record["file_name"],
                            ingestion_action="REMOVED",
                            execution_status="SUCCESS",
                            http_status_code=http_status,
                            start_time=start_time,
                            volume_path=record["volume_path"]
                        )
                    )

                else:

                    # Preserve existing state on access or server errors
                    discovered_urls.add(url)

                    audit_records.append(
                        create_audit_record(
                            run_id=run_id,
                            source_system="BLS",
                            source_url=url,
                            file_name=record["file_name"],
                            ingestion_action="CHECK",
                            execution_status="FAILED",
                            http_status_code=http_status,
                            start_time=start_time,
                            error_message=type(error).__name__
                        )
                    )

            except Exception as error:

                # Preserve existing state on network failures
                discovered_urls.add(url)

                audit_records.append(
                    create_audit_record(
                        run_id=run_id,
                        source_system="BLS",
                        source_url=url,
                        file_name=record["file_name"],
                        ingestion_action="CHECK",
                        execution_status="FAILED",
                        start_time=start_time,
                        error_message=type(error).__name__
                    )
                )

        # Prepare soft-delete records for confirmed removals
        removed_records = mark_removed_files(
            manifest=manifest,
            discovered_urls=discovered_urls,
            run_id=run_id,
            discovery_complete=True
        )

        manifest_records.extend(removed_records)
        audit_records.extend(confirmed_removals)

        print(f"Removed files: {len(removed_records)}")

    return manifest_records, audit_records