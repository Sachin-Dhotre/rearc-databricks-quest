"""Centralized configuration for the ingestion framework."""

# BLS source configuration
BLS_BASE_URL = "https://download.bls.gov/pub/time.series/pr/"

# Population API configuration
POPULATION_API_URL = (
    "https://honolulu-api.datausa.io/tesseract/data.jsonrecords"
)

POPULATION_PARAMS = {
    "cube": "acs_yg_total_population_1",
    "drilldowns": "Year,Nation",
    "locale": "en",
    "measures": "Population"
}

# HTTP request configuration
REQUEST_TIMEOUT = 60
MAX_RETRIES = 3
BACKOFF_FACTOR = 2
RETRY_STATUS_CODES = (429, 500, 502, 503, 504)

# Unity Catalog configuration
RAW_SCHEMA = "raw"
OPS_SCHEMA = "ops"
VOLUME_NAME = "landing"


def get_config(catalog: str) -> dict:
    """Generate environment-specific storage paths and table names."""

    return {
        "catalog": catalog,
        "volume_path": f"/Volumes/{catalog}/{RAW_SCHEMA}/{VOLUME_NAME}",
        "manifest_table": f"{catalog}.{OPS_SCHEMA}.ingestion_manifest",
        "audit_table": f"{catalog}.{OPS_SCHEMA}.ingestion_audit"
    }