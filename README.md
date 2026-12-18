# US productivity and population on Databricks

[Results](#results) · [Architecture](#architecture) · [Setup](#setup) · [Verification](#verification) · [Recovery](#recovery) · [Engineering decisions](PROCESS.md)

One Lakeflow job collects US Bureau of Labor Statistics (BLS) files and Census population estimates from Data USA. Analysts can query three Gold views or use the **US Productivity & Population Insights** dashboard.

## Results

December 2026 development run. Future releases can change these figures.

| Business question | Answer | Gold view |
| --- | --- | --- |
| How much did US population vary from 2013 to 2018? | Mean **322,069,808** people. Standard deviation **3,796,119.94** across six years. | `population_statistics` |
| Which year had the highest sum of quarterly values for each series? | **337 series**. 282 winners had four quarters, one had three and 54 series had only annual data. | `best_year_by_series` |
| How did Q1 manufacturing hours change each year? | **39 observations** from 1988 to 2026. Eleven years matched US population estimates. The other 28 keep their hours value. | `manufacturing_hours_population` |

Compare scores within a series. Adding quarterly rates gives a ranking score. It does not measure compounded annual growth. The hours measure is the annualized percentage change from the previous quarter. Missing population estimates appear as nulls.

[Read the Spark SQL](pipelines/dataquest_medallion_pipeline/transformations/gold.sql) · [Compare the PySpark implementation](tests/05_gold_pyspark_validation.ipynb)

## Architecture

```mermaid
flowchart TD
    B["BLS directory"] --> I["1 · Python ingestion"]
    U["Data USA API"] --> I
    I --> V["Raw volume · original files"]
    I --> M["Manifest · active versions"]
    I --> A["Audit · request history"]
    subgraph P["2 · Spark Declarative Pipeline"]
        R["Bronze · 10 streaming tables"] --> S["Silver · 3 dimensions and 2 facts"]
        S --> G["Gold · 3 materialized views"]
    end
    V -->|Auto Loader| R
    M -->|Filename and hash| S
    G --> D["Dashboard"]
    G --> Q["Analyst queries"]
    classDef input fill:#e9f2ff,stroke:#426997,color:#183552
    classDef output fill:#e1f5ec,stroke:#26785b,color:#134535
    class B,U,V,M,A input
    class G,D,Q output
```

**Run the [job](resources/job.yml) to fetch new data.** It starts the [pipeline](resources/pipeline.yml) only after ingestion succeeds. Running the pipeline alone reads files already in the Volume.

Each environment uses one catalog in Unity Catalog. Files land in `raw.landing`. The `ops` schema tracks the manifest and audit. The `bronze`, `silver` and `gold` schemas hold the data.

## Setup

### 1. Prepare the workspace

- Clone this repository into a Databricks Git folder. Use Unity Catalog, serverless compute and an authenticated Databricks CLI with bundle support. The tested CLI version was 1.31.0.
- Check network access to both sources and availability of `requests` and `beautifulsoup4`. The setup identity needs permission to create the catalog and its objects. The deployment identity needs job and pipeline permissions and access to the input and output data.
- Run [01_create_resources](setup/01_create_resources.ipynb) followed by [02_create_operational_tables](setup/02_create_operational_tables.ipynb). Use the same `catalog` widget in both. The default is `dataquest_dev`.

### 2. Check the deployment settings

Open a terminal in the repository root. Confirm the CLI points to the intended workspace. The [bundle](databricks.yml) defines one target, `dev`.

| Setting | Default | When to change it |
| --- | --- | --- |
| `BUNDLE_VAR_catalog` | `dataquest_dev` | Match the setup widget. Use letters, digits and underscores, starting with a letter or underscore. A separate environment needs its own target and catalog to avoid redirecting the existing job. |
| `BUNDLE_VAR_contact_email` | Deploying user's email | Set a monitored address for BLS identification and failure alerts. Keep personal values out of Git. |

Set any overrides in the shell before running bundle commands.

<details>
<summary><strong>Already have a job and pipeline in the UI?</strong> Bind them once before deployment.</summary>

Skip this step for a new installation. Check both workspace IDs, replace the placeholders and review each import prompt.

```bash
databricks bundle deployment bind medallion <pipeline-id> -t dev
databricks bundle deployment bind dataquest <job-id> -t dev
```

</details>

### 3. Deploy and run

Run one command at a time. **Review the plan before deploying.** Expect one job and one pipeline. For bound resources, expect updates to the existing IDs.

```bash
databricks bundle validate -t dev
databricks bundle plan -t dev
databricks bundle deploy -t dev
databricks bundle summary -t dev
databricks bundle run dataquest -t dev
```

Deployment uploads runtime code and configures the resources. The summary lists their links. The last command starts the job. Setup, exploration and test notebooks stay in the Git folder.

## Verification

1. In **Jobs & Pipelines**, open `dataquest_end_to_end_job`. Confirm both tasks succeeded and inspect the pipeline graph and expectations.
2. Use [ingestion validation](tests/03_ingestion_validation.ipynb) to check the manifest and audit. The ingestion notebook prints its own UUID, separate from the Lakeflow run ID. The tested run had 12 active BLS files and one Data USA response. A repeat skipped all 13 writes.
3. Check Silver against the active source and the previous successful release. Bronze can contain older versions. Investigate unexplained drops before sharing results.

```sql
USE CATALOG dataquest_dev;

SELECT COUNT(*) AS observations,
       COUNT(DISTINCT series_id) AS series,
       COUNT_IF(period IN ('Q01','Q02','Q03','Q04')) AS quarterly,
       COUNT_IF(period = 'Q05') AS annual,
       COUNT(DISTINCT series_id, year, period) AS unique_keys
FROM silver.fact_bls_observations;
```

| Observations | Unique keys | Series | Quarterly | Annual |
| ---: | ---: | ---: | ---: | ---: |
| 92,449 | 92,449 | 337 | 72,602 | 19,847 |

### Query the answers

Run each query separately in the same catalog. The second puts partial and annual-only cases first. The third shows recent years, including the 2020 gap.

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

<details>
<summary><strong>Repeat the validation notebooks</strong> for file reuse, stable results and SQL versus PySpark</summary>

These checks are manual. Pipeline expectations run automatically.

- [HTTP](tests/01_http_client_test.ipynb) and [storage](tests/02_storage_test.ipynb) check conditional requests and file reuse. Provide a valid contact for HTTP requests.
- Run [Silver validation](tests/04_silver_validation.ipynb) through `before_run`. Rerun the job with unchanged sources. In the original session, run the final comparison cell. Expect five PASS results. Without the intervening run, the test compares the same snapshot with itself.
- Run [Gold validation](tests/05_gold_pyspark_validation.ipynb) against the same catalog. It compares all three SQL results with PySpark in both directions.

</details>

## Recovery

The job runs on demand and emails the configured contact on failure. For recurring runs, agree on a refresh schedule, add it to [job.yml](resources/job.yml) and redeploy. A manifest trigger could retrigger the job because every run updates the manifest.

| Symptom | What to do |
| --- | --- |
| Ingestion failed | Check task logs, contact, Volume access and `ops.ingestion_audit` using the printed UUID. Early failures may have no audit entry. Fix the cause and rerun the job. |
| Required BLS file missing | Check the listing, direct URL and manifest. For a renamed or changed input, update the parser and dependency check together. Rerun ingestion first. |
| Pipeline expectation failed | Locate the rule, source and hash. If inputs are valid, fix the logic and repair the pipeline task. If inputs changed, rerun the job. Check all three views because independent tables can refresh separately. |
| Job succeeded but coverage fell | Hold publication. Compare hashes, row counts and missing periods with the prior release. Confirm the change or correct the input. A normal retry keeps checkpoints. |

## Analyst access and dashboard

These are separate workspace steps. The bundle deploys the job and pipeline.

1. Create the `dataquest_analysts` account group. A grant administrator can run [03_unity_catalog_governance](setup/03_unity_catalog_governance.ipynb). It targets `dataquest_dev` explicitly. Verify grants and test access as a non-admin analyst.
2. Add the three Gold views to the dashboard. Use two population counters and a searchable best-year table. Apply sector and measure filters only to that table.
3. Show a year-ordered detail table and separate trend charts for hours and population. Label the annualized rate and leave the 2020 gap visible. Manage dashboard sharing separately.
