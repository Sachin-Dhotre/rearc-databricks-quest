# Databricks results and execution evidence

[Project overview](../README.md) · [Business rules](../PROCESS.md#business-rules) · [Supporting evidence](#supporting-evidence) · [Verification queries](#verification-queries)

These captures show the December 2026 development results. The pipeline overview and job details show separate successful runs. Select an image to inspect it at full size.

## Pipeline graph

The completed Spark Declarative Pipeline connects Bronze inputs to Silver tables and three Gold views.

[![Pipeline graph](01-pipeline.png)](01-pipeline.png)

## Unity Catalog inventory

The inventory lists 18 published datasets across 10 Bronze, 5 Silver and 3 Gold objects.

[![Unity Catalog inventory](02-tables.png)](02-tables.png)

## US population, 2013–2018

Across six annual estimates, the mean was **322,069,808** people and the population standard deviation was **3,796,119.94**.

[![US population, 2013–2018](03-population.png)](03-population.png)

## Best year by series

All **337 series** appear. The first three rows illustrate a complete year, an annual-only series and a partial year. For PRS32006212, three quarters in 1987 sum to 18.7.

[![Best year by series](04-best-year.png)](04-best-year.png)

## Q1 manufacturing hours and population

The result retains **39 years** for PRS30006032. In 2020, the hours change was −7.0% and population was unavailable. Both neighboring years have population estimates.

[![Q1 manufacturing hours and population](05-manufacturing.png)](05-manufacturing.png)

## Supporting evidence

<details>
<summary>Lakeflow job</summary>

Ingestion succeeded in 33 seconds. The dependent pipeline succeeded in 2 minutes 2 seconds. Total elapsed time was 2 minutes 36 seconds.

[![Lakeflow job](06-job.png)](06-job.png)

</details>

<details>
<summary>Dashboard overview</summary>

Population counters, sector and measure filters, and a searchable series table.

[![Dashboard overview](07a-dashboard.png)](07a-dashboard.png)

</details>

<details>
<summary>Dashboard trends</summary>

The gap in the population chart marks the missing 2020 estimate. The manufacturing series continues through that year.

[![Dashboard trends](07b-dashboard.png)](07b-dashboard.png)

</details>

<details>
<summary>Bundle validation and resource summary</summary>

The dev bundle passed validation. The summary lists the job and pipeline. The job and pipeline screenshots show successful execution.

[![Bundle validation and resource summary](08-deployment.png)](08-deployment.png)

</details>

<details>
<summary>Analyst grants</summary>

The group has USE CATALOG and Gold USE SCHEMA and SELECT. These results show group grants. Effective permissions also depend on other memberships.

[![Analyst grants](09-grants.png)](09-grants.png)

</details>

<details>
<summary>Ingestion reruns</summary>

Each of the five displayed runs skipped all 13 resources and recorded zero failures. The 1,401 downloaded bytes per run match the population JSON response size.

[![Ingestion reruns](10-rerun.png)](10-rerun.png)

</details>

## Verification queries

In SQL Editor, run this read-only query. Replace `dataquest_dev` if you used another catalog. The development run published 10 Bronze, 5 Silver and 3 Gold datasets. The type filter excludes internal managed backing tables. Temporary pipeline views are outside this inventory.

```sql
SELECT table_catalog, table_schema, table_name, table_type
FROM dataquest_dev.information_schema.tables
WHERE table_schema IN ('bronze', 'silver', 'gold')
  AND table_type IN ('STREAMING_TABLE', 'MATERIALIZED_VIEW')
ORDER BY CASE table_schema WHEN 'bronze' THEN 1 WHEN 'silver' THEN 2 ELSE 3 END,
         table_name;
```

### Query the Gold views

Run each statement separately. Keep the source view, column labels and result count visible. The second query puts one example of each status first and keeps all series in the result.

```sql
SELECT * FROM dataquest_dev.gold.population_statistics;
```

```sql
WITH examples AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY data_status ORDER BY series_id
  ) AS display_order
  FROM dataquest_dev.gold.best_year_by_series
)
SELECT series_id, series_title, best_year, best_year_value, quarter_count, data_status
FROM examples
ORDER BY display_order, data_status, series_id;
```

```sql
SELECT series_id, period, year, hours_worked_pct_change, population
FROM dataquest_dev.gold.manufacturing_hours_population
ORDER BY year DESC;
```
