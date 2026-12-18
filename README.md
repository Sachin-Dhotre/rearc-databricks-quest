# US productivity and population on Databricks

[Results](#results) · [Screenshots](screenshots/) · [Setup](#setup) · [Verification](#verification) · [Design decisions](PROCESS.md) · [Recovery](PROCESS.md#recovery)

## Business objective

Give analysts a repeatable way to compare US productivity and population without downloading and reconciling files by hand. One Lakeflow job collects Bureau of Labor Statistics (BLS) files and Census estimates from Data USA. Analysts can query three Gold views or use the **US Productivity & Population Insights** dashboard.

## Results

December 2026 development run. These figures can change with new releases.

| Question | Answer | Gold view |
| --- | --- | --- |
| How much did US population vary in 2013–2018? | Mean **322,069,808** people. Population standard deviation **3,796,119.94** across six years. | `population_statistics` |
| Which year had the largest quarterly sum for each series? | **337 series**. 282 winners had four quarters, one had three and 54 series had no quarterly data. | `best_year_by_series` |
| How did Q1 manufacturing hours change each year? | **39 years** from 1988 to 2026. Eleven matched population estimates. The other 28 retain their hours value. | `manufacturing_hours_population` |

Gold reports the population standard deviation for the full six-year interval. Treating those years as a sample gives **4,158,441.04** for comparison.

Compare scores within a series. Summed percentage changes rank years but do not measure compounded growth. The hours view reports the annualized change from the preceding quarter. Missing population stays null.

[Gold SQL](pipelines/dataquest_medallion_pipeline/transformations/gold.sql) · [Equivalent PySpark and validation](tests/05_gold_pyspark_validation.ipynb) · [Business rules](PROCESS.md#business-rules)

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

Run the [job](resources/job.yml) to check external sources. It starts the [pipeline](resources/pipeline.yml) after ingestion succeeds. The pipeline alone reads already landed files. Each environment uses one catalog with fixed `raw`, `ops`, `bronze`, `silver` and `gold` schemas.

## Repository guide

| Path | Purpose |
| --- | --- |
| [setup/](setup/) | Catalog, schemas, Volume, operational tables and grants |
| [exploration/](exploration/) | Source profiling and file comparisons |
| [ingestion/](ingestion/) | HTTP requests, file storage, manifest and audit |
| [pipelines/](pipelines/dataquest_medallion_pipeline/transformations/) | Bronze, Silver and Gold definitions |
| [tests/](tests/) | Manual checks and alternative PySpark answers |
| [resources/](resources/) and [databricks.yml](databricks.yml) | Job, pipeline and deployment settings |
| [screenshots/](screenshots/) | Pipeline, table inventory and the three query results |

## Setup

1. Clone the repository into a Databricks Git folder. Use Unity Catalog, serverless compute and an authenticated Databricks CLI with bundle support (tested with 1.31.0). Check access to both sources and availability of `requests` and `beautifulsoup4`.
2. Run [01_create_resources](setup/01_create_resources.ipynb) then [02_create_operational_tables](setup/02_create_operational_tables.ipynb) with the same `catalog` widget. Setup needs permission to create the catalog and objects. Deployment needs job, pipeline and data access.
3. Open a terminal at the repository root. Confirm the workspace and the `dev` target. The default catalog is `dataquest_dev`. The deploying user's email identifies BLS requests and receives failure alerts.

<details>
<summary>Override defaults or adopt existing workspace resources</summary>

Set `BUNDLE_VAR_contact_email` to a monitored address if needed. Keep personal values out of Git. Set `BUNDLE_VAR_catalog` to match setup. Use letters, digits and underscores, starting with a letter or underscore. For an independent environment, create a separate target and catalog to avoid redirecting existing resources.

When adopting an existing pipeline and job, verify both IDs, replace the placeholders and bind once. Review each import prompt. Skip binding on a new installation.

```bash
databricks bundle deployment bind medallion <pipeline-id> -t dev
databricks bundle deployment bind dataquest <job-id> -t dev
```

</details>

### Deploy and run

Run one command at a time. **Review the plan before deployment.** Expect one job and one pipeline, or updates to the bound IDs. Only the last command starts the job.

```bash
databricks bundle validate -t dev
databricks bundle plan -t dev
databricks bundle deploy -t dev
databricks bundle summary -t dev
databricks bundle run dataquest -t dev
```

The bundle uploads runtime code. Setup, exploration and test notebooks stay in Git. [Analyst permissions and dashboard setup](PROCESS.md#deployment-and-access) are separate workspace steps.

## Verification

1. Open `dataquest_end_to_end_job` in **Jobs & Pipelines**. Check both tasks, the graph and expectations.
2. Run [ingestion validation](tests/03_ingestion_validation.ipynb). The tested run had 12 active BLS files and one Data USA response. A repeat skipped all 13 writes.
3. Compare Silver with the active source and previous release. Investigate unexpected drops before sharing results. Bronze can contain older versions.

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

Run each query separately in the same catalog. The second puts exceptional cases first. The third shows the 2020 population gap alongside recent estimates.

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

[Repeat the tests](PROCESS.md#repeat-the-tests) · [Monitor and recover a run](PROCESS.md#operations) · [Capture the results](screenshots/)
