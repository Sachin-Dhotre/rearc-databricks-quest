# US productivity and population on Databricks

A research analyst can use three Gold views to explore US population, find the highest quarterly sum for each BLS series and compare first-quarter manufacturing hours with population. The workflow keeps the original files, tracks revisions and flags gaps that affect the interpretation of the results.

## Results from the December 2026 development run

| Question | Gold view | What the analyst sees |
| --- | --- | --- |
| How did US population vary across 2013–2018? | `population_statistics` | Six annual estimates. Mean **322,069,808** people and population standard deviation **3,796,119.94** people. |
| Which year had the largest sum of quarterly values for each series? | `best_year_by_series` | **337 series**. 282 winners have four quarters, one has three, and 54 annual-only series have no eligible year. |
| How did manufacturing hours change in Q1, and what was the US population that year? | `manufacturing_hours_population` | **39 years** from 1988 through 2026. Eleven have matching population estimates. The other 28 retain the BLS observation with a null population. |

**How to read the results.** Compare quarterly sums within a single series. Summed rates give a ranking score. Annual growth requires a separate calculation. For a four-quarter winner, filter on `COMPLETE_YEAR`. This filter hides partial winners. To rank only complete years, filter the candidate years before ranking. The hours view reports the BLS annualized percentage change from the preceding quarter. A blank population means the source supplied no estimate for that year.

[Engineering decisions and profiling](PROCESS.md) · [Gold SQL](pipelines/dataquest_medallion_pipeline/transformations/gold.sql) · [Equivalent PySpark and tests](tests/05_gold_pyspark_validation.ipynb) · [Run and verify](#verify-a-run)

## Architecture

```mermaid
flowchart TD
    bls["BLS directory · 12 files"] --> ingest
    usa["Data USA · 1 JSON response"] --> ingest
    subgraph job["Lakeflow Job · one run at a time"]
        ingest["01 · Python ingestion"]
        ingest --> volume["raw.landing · files by content hash"]
        ingest --> manifest["ops.ingestion_manifest · active versions"]
        ingest --> audit["ops.ingestion_audit · request outcomes"]
        subgraph sdp["02 · Spark Declarative Pipeline"]
            bronze["Bronze · 10 streaming tables"]
            silver["Silver · 3 dimensions and 2 facts"]
            gold["Gold · 3 materialized views"]
            bronze --> silver
            silver --> gold
        end
        volume -->|Auto Loader| bronze
        manifest -->|Active filename and hash| silver
    end
    gold --> dashboard["US Productivity & Population Insights"]
    gold --> analyst["Analyst SQL access"]
    classDef source fill:#eef5ff,stroke:#4979ac,color:#142e48
    classDef served fill:#e2f5ec,stroke:#238462,color:#10392d
    class bls,usa,volume,manifest,audit source
    class gold,dashboard,analyst served
```

The arrows show data dependencies. The [job](resources/job.yml) starts the [pipeline](resources/pipeline.yml) only after ingestion succeeds. Run the job to check external sources. Running the pipeline alone processes files already in the Volume. Unity Catalog groups the objects under one environment catalog with fixed `raw`, `ops`, `bronze`, `silver` and `gold` schemas.

The [bundle](databricks.yml) deploys the job, pipeline and runtime code. Catalog setup, analyst grants and the dashboard are separate workspace steps. All three answers are accessible through SQL without the dashboard.

## Set up a workspace

Use a Databricks workspace with Unity Catalog, serverless compute, access to both source endpoints and an authenticated Databricks CLI with bundle support. The development run used CLI 1.31.0. The ingestion environment needs Python packages `requests` and `beautifulsoup4`. Clone this repository into a Databricks Git folder. Use an identity with permission to create the catalog and its objects, deploy jobs and pipelines, and read and write the landing volume.

1. Run [01_create_resources](setup/01_create_resources.ipynb) and then [02_create_operational_tables](setup/02_create_operational_tables.ipynb) in the workspace. Set the same `catalog` widget in both. The default is `dataquest_dev`.
2. Open a terminal at the repository root. Confirm that the CLI is connected to the intended workspace. The bundle uses the deploying user's email for BLS identification and failure notifications. If necessary, set `BUNDLE_VAR_contact_email` to a monitored address in the shell before deployment. Keep personal values out of Git.
3. Run the commands below one at a time. Review the plan before deploying. A new workspace should create one job and one pipeline. If adopting existing resources, follow the binding instructions below first.

```bash
databricks bundle validate -t dev
databricks bundle plan -t dev
databricks bundle deploy -t dev
databricks bundle summary -t dev
databricks bundle run dataquest -t dev
```

Validation checks the configuration. Planning previews resource changes. Deployment uploads the runtime files and configures the resources. The summary lists the deployed resources. The final command runs the two-task job. Setup, exploration and test notebooks stay in the Git folder.

The bundle defines one target, `dev`. To try a different catalog, set `BUNDLE_VAR_catalog` to the same name used in setup before running the commands. Use letters, digits and underscores, starting with a letter or underscore. Changing this variable on the same target can redirect existing resources. For an independent environment, define a separate target and catalog first.

### Adopting an existing UI job and pipeline

Skip this on a fresh installation. To keep an existing pipeline and job, verify their IDs in the workspace and bind each once before the first deployment. Replace the placeholders with the actual IDs.

```bash
databricks bundle deployment bind medallion <pipeline-id> -t dev
databricks bundle deployment bind dataquest <job-id> -t dev
```

Review each import prompt, then run the plan again. Confirm that it updates the intended resources without creating duplicates.

## Verify a run

1. In **Jobs & Pipelines**, open `dataquest_end_to_end_job`. Check both tasks and open the pipeline update to inspect the graph and expectations. The ingestion notebook prints a UUID that identifies its audit records. It differs from the Lakeflow run ID.
2. Open [ingestion validation](tests/03_ingestion_validation.ipynb) for active resources and request outcomes. In this snapshot, all 12 BLS files and one Data USA response were active. A repeat run skipped all 13 writes.
3. Use the query below in the SQL editor. Compare it with the previous successful release and the provider's coverage. Investigate unexplained drops before distributing results. New releases can legitimately change these counts.

```sql
USE CATALOG dataquest_dev;

SELECT COUNT(*) AS observations,
       COUNT(DISTINCT series_id) AS series,
       COUNT_IF(period IN ('Q01','Q02','Q03','Q04')) AS quarterly,
       COUNT_IF(period = 'Q05') AS annual,
       COUNT(DISTINCT series_id, year, period) AS unique_keys
FROM silver.fact_bls_observations;
```

The development snapshot returned **92,449 observations**, **337 series**, **72,602 quarterly**, **19,847 annual** and **92,449 unique keys**. For a revised file, compare Silver with the active source version. Bronze can include several historical versions.

### Inspect the three outputs

Run each query separately in the same catalog. The second query puts the exceptional cases first. The third brings the 2020 population gap into view alongside years with valid estimates.

```sql
SELECT * FROM gold.population_statistics;

SELECT series_id, series_title, best_year, best_year_value, quarter_count, data_status
FROM gold.best_year_by_series
ORDER BY CASE data_status WHEN 'PARTIAL_YEAR' THEN 1
                          WHEN 'NO_QUARTERLY_DATA' THEN 2 ELSE 3 END, series_id;

SELECT year, hours_worked_pct_change, population
FROM gold.manufacturing_hours_population
ORDER BY year DESC;
```

### Repeat the checks

- [HTTP](tests/01_http_client_test.ipynb) and [storage](tests/02_storage_test.ipynb) exercise conditional requests and file reuse. Use a valid signed-in contact for the HTTP check.
- In [Silver validation](tests/04_silver_validation.ipynb), run through the cell that captures `before_run`. Rerun the job with unchanged sources. Run the final comparison cell in the original session and check for five PASS results. Running both cells back to back only compares the same run.
- Run [Gold validation](tests/05_gold_pyspark_validation.ipynb) with the same catalog. Each question has a separate PySpark implementation and compares both directions against published SQL output. These notebooks are manual checks. Pipeline expectations run on each update.

## Operations and recovery

The job runs on demand and emails the configured contact on failure. For recurring delivery, agree on freshness requirements with the analyst, add a schedule to [job.yml](resources/job.yml) and redeploy. Avoid a trigger on the manifest because the job updates it even on unchanged checks.

| Symptom | First action | Recovery |
| --- | --- | --- |
| Ingestion fails | Check task logs, contact, Volume access and `ops.ingestion_audit` for the printed UUID. Early setup or discovery failures may precede audit writes. | Resolve the error and rerun the whole job. Successful files may already be recorded. |
| Required BLS file missing | Compare the directory, direct URL and active manifest. Check for a renamed file or changed layout. | Confirm the replacement and update the parser and dependency check together if needed. Rerun ingestion first. |
| An expectation fails | Identify the failing dataset and rule, then inspect its source file and hash. Some independent tables may already have refreshed. | With unchanged valid inputs, repair the failed pipeline task after correcting the logic. For a source correction, rerun the whole job. Recheck all three answers. |
| Job succeeds but coverage drops | Hold publication. Compare active hashes, source row counts, missing periods and prior results. | Confirm the change with the provider or correct the input before releasing the dashboard. A routine retry uses the existing checkpoints. |

### Analyst access and dashboard

Create the `dataquest_analysts` account group before running [03_unity_catalog_governance](setup/03_unity_catalog_governance.ipynb) as a grant administrator. This optional notebook explicitly targets `dataquest_dev`. Verify the grants and test effective access with a non-admin analyst before rollout.

To recreate the UI dashboard, add the three Gold views as datasets. Use two counters for the population statistics, a searchable series table with sector and measure filters, and a year-ordered table with separate trend charts for manufacturing hours and population. Keep 2020 visible as a gap. Scope the series filters to the series table and label hours as an annualized rate. Dashboard sharing is managed separately from table grants.

