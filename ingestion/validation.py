"""Pre-ingestion configuration and infrastructure validation."""


def validate_config(config, contact_email, spark, dbutils):
    """Validate runtime parameters and required resources."""

    if not contact_email.strip() or "@" not in contact_email:
        raise ValueError("A valid BLS contact email is required.")

    if not config["catalog"].strip():
        raise ValueError("Catalog name cannot be empty.")

    for key in ["manifest_table", "audit_table"]:
        if not spark.catalog.tableExists(config[key]):
            raise ValueError(f"Required table missing: {config[key]}")

    dbutils.fs.ls(config["volume_path"])