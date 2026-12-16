"""Raw file storage and content integrity utilities."""

import hashlib
from pathlib import Path


def calculate_checksum(content: bytes) -> str:
    """Calculate the SHA-256 checksum of downloaded content."""

    return hashlib.sha256(content).hexdigest()


def write_raw_file(
    volume_path: str,
    source_system: str,
    file_name: str,
    content: bytes
) -> tuple[str, str]:
    """Store raw content using a deterministic, hash-based path."""

    for name in (source_system, file_name):
        if not name or name in (".", "..") or "/" in name or "\\" in name:
            raise ValueError(f"Invalid path component: {name}")

    content_hash = calculate_checksum(content)

    directory = (
        Path(volume_path)
        / source_system.lower()
        / content_hash
    )

    directory.mkdir(parents=True, exist_ok=True)

    file_path = directory / file_name

    if file_path.exists():
        if calculate_checksum(file_path.read_bytes()) == content_hash:
            return str(file_path), content_hash

    file_path.write_bytes(content)

    if calculate_checksum(file_path.read_bytes()) != content_hash:
        raise IOError(f"File integrity check failed: {file_name}")

    return str(file_path), content_hash