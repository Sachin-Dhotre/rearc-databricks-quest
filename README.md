
# Rearc Databricks Quest

A data engineering solution for BLS productivity and US population analytics using Databricks, PySpark, Spark SQL and Delta Lake.

## Choose the environment

Use one Unity Catalog catalog per environment, for example `dataquest_dev` or
`dataquest_prod`. The schemas stay fixed at `raw`, `ops`, `bronze`, `silver`
and `gold`. Use a catalog name starting with a letter or underscore and containing
only letters, digits and underscores.

1. Run the two notebooks under `setup/` in numeric order. Set the `catalog`
   widget before running each notebook. The interactive default is `dataquest_dev`.
2. Run `ingestion/run_ingestion` with the same `catalog` and a valid
   `contact_email` for the BLS User-Agent. Supply the email at runtime.
   Check notebook metadata for saved widget values before committing.
3. Configure a separate pipeline per environment. Select the same default
   catalog and the `bronze` schema. Under **Configuration**, set
   `dataquest.catalog` to the catalog name. This setting is required by both
   Python and SQL. Include the Python and SQL sources under
   `pipelines/dataquest_medallion_pipeline/transformations/`.
4. Run the pipeline after successful ingestion. Use the same `catalog` widget
   for the storage, ingestion, Silver and Gold checks under `tests/`.
   Run each notebook from the top after changing the widget. For the Silver
   comparison, run the pipeline again between collecting the baseline and comparing.
   The HTTP test and BLS exploration notebooks use the signed-in user's email
   as the BLS contact. Run those interactively with a valid contact identity.

For bundle deployment, pass one catalog variable to the notebook parameters,
pipeline default catalog and pipeline configuration key `dataquest.catalog`.
