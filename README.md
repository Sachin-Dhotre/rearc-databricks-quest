# US productivity and population on Databricks

This project turns BLS productivity files and US Census population estimates into three analyst-facing Gold views. [PROCESS.md](PROCESS.md) explains the design, assumptions, validation and limitations.

| Business question | Gold view | Result in the tested snapshot |
| --- | --- | --- |
| How large was the US population across 2013–2018? | `population_statistics` | Mean 322,069,808 and population standard deviation 3,796,119.94 |
| Which year had the highest sum of quarterly values for each series? | `best_year_by_series` | 337 series, including 54 without quarterly data |
| How did Q1 manufacturing hours change, and what was the population that year? | `manufacturing_hours_population` | 39 years, 11 with population estimates |

Review the [Spark SQL definitions](pipelines/dataquest_medallion_pipeline/transformations/gold.sql) alongside the [PySpark alternatives and comparison tests](tests/05_gold_pyspark_validation.ipynb).

## Set up a workspace

Use a Databricks workspace with Unity Catalog, serverless compute, access to both source endpoints and an authenticated Databricks CLI with bundle support. The development run used CLI 1.31.0. Clone this repository into a Databricks Git folder. Use an identity with permission to create the catalog and its objects, deploy jobs and pipelines, and read and write the landing volume.

1. Run [01_create_resources](setup/01_create_resources.ipynb) and then [02_create_operational_tables](setup/02_create_operational_tables.ipynb) in the workspace. Set the same `catalog` widget in both. The default is `dataquest_dev`.
2. Open a terminal at the repository root. Confirm that the CLI is connected to the intended workspace. The bundle uses the deploying user's email for BLS identification and failure notifications. If necessary, set `BUNDLE_VAR_contact_email` to a monitored address in the shell before deployment. Keep personal values out of Git.
3. Run the commands below one at a time. Review the plan before deploying. A new workspace should create one job and one pipeline. If adopting existing resources, follow the binding instructions below first.

```bash
databricks bundle validate -t dev
databricks bundle plan -t dev
databricks bundle deploy -t dev
databricks bundle run dataquest -t dev
```

Validation checks the configuration. Planning previews resource changes. Deployment uploads the runtime files and configures the resources. The final command runs the two-task job. Setup, exploration and test notebooks stay in the Git folder.

The bundle defines one target, `dev`. To try a different catalog, set `BUNDLE_VAR_catalog` to the same name used in setup before running the commands. Use letters, digits and underscores, starting with a letter or underscore. Changing this variable on the same target can redirect existing resources. For an independent environment, define a separate target and catalog first.

### Adopting an existing UI job and pipeline

Skip this on a fresh installation. To keep an existing pipeline and job, verify their IDs in the workspace and bind each once before the first deployment. Replace the placeholders with the actual IDs.

```bash
databricks bundle deployment bind medallion <pipeline-id> -t dev
databricks bundle deployment bind dataquest <job-id> -t dev
```

Review each import prompt, then run the plan again. Confirm that it updates the intended resources without creating duplicates.

## Verify and operate

- In **Jobs & Pipelines**, open `dataquest_end_to_end_job`. Confirm that `01_source_ingestion` succeeded before `02_medallion_pipeline`. Inspect the pipeline graph and expectations.
- In [tests](tests/), notebooks 01 and 02 exercise HTTP requests and storage. Notebook 03 shows the manifest and audit. Use a valid signed-in contact for the HTTP test.
- Run 04 through its Silver baseline, rerun the job with unchanged sources, then run the comparison cells in the same session. Run 05 to compare all three Gold results with PySpark. Use the setup catalog in each applicable widget.
- For optional read-only access, create the `dataquest_analysts` account group and run [03_unity_catalog_governance](setup/03_unity_catalog_governance.ipynb) as a grant administrator. This notebook explicitly targets `dataquest_dev`. Review the catalog and group before using it elsewhere.
- The job runs on demand. For recurring runs, add a schedule to [job.yml](resources/job.yml) and redeploy. On failure, inspect the failed task, the ingestion audit or the pipeline expectation details. Resolve the cause and rerun the job. Avoid a full refresh for routine retries.
