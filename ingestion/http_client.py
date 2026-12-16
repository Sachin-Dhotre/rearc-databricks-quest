"""Reusable HTTP client for external data ingestion."""

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config import (
    REQUEST_TIMEOUT,
    MAX_RETRIES,
    BACKOFF_FACTOR,
    RETRY_STATUS_CODES
)


def create_session(contact_email: str) -> requests.Session:
    """Create an HTTP session with retry and backoff policies."""

    session = requests.Session()

    session.headers.update({
        "User-Agent": f"DataQuest/1.0 (contact: {contact_email})"
    })

    retry_strategy = Retry(
        total=MAX_RETRIES,
        backoff_factor=BACKOFF_FACTOR,
        status_forcelist=RETRY_STATUS_CODES,
        allowed_methods=["GET"],
        respect_retry_after_header=True
    )

    adapter = HTTPAdapter(max_retries=retry_strategy)

    session.mount("https://", adapter)

    return session


def fetch_resource(
    session: requests.Session,
    url: str,
    last_modified: str | None = None,
    params: dict | None = None
) -> requests.Response:
    """Fetch a resource with optional conditional download support."""

    headers = {}

    if last_modified:
        headers["If-Modified-Since"] = last_modified

    response = session.get(
        url,
        headers=headers,
        params=params,
        timeout=REQUEST_TIMEOUT
    )

    response.raise_for_status()

    return response