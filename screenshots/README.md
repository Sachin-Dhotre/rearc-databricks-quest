# Databricks screenshots

[Project overview](../README.md) · [Result queries](../README.md#query-the-answers) · [Business rules](../PROCESS.md#business-rules)

The five captures below show the pipeline, published datasets and three business answers. Use one successful run for all captures. The example counts come from the December 2026 development run.

| File | What to show |
| --- | --- |
| `01-pipeline.png` | Open **Jobs & Pipelines → dataquest_medallion_pipeline**. Select the completed update, fit the graph to the canvas and show the status and Bronze-to-Gold dependencies. |
| `02-tables.png` | Show the catalog, schemas, names and object types. Use the inventory query below or separate Catalog Explorer captures if the list is too tall. |
| `03-population.png` | Show the single result row with 2013–2018, six years, mean and standard deviation. Keep the exact values visible. |
| `04-best-year.png` | Show the series ID, readable title, winning year, sum, quarter count and status. Include a complete winner, the partial winner and an annual-only series. |
| `05-manufacturing.png` | Show `PRS30006032`, `Q01`, year, percentage change and population. Include 2019–2021 so the missing 2020 estimate is visible. |

## Capture the tables

In SQL Editor, run this read-only query. Replace `dataquest_dev` if you used another catalog. The development run published 10 Bronze, 5 Silver and 3 Gold datasets. The type filter excludes internal managed backing tables. Temporary pipeline views are outside this inventory.

```sql
SELECT table_catalog, table_schema, table_name, table_type
FROM dataquest_dev.information_schema.tables
WHERE table_schema IN ('bronze', 'silver', 'gold')
  AND table_type IN ('STREAMING_TABLE', 'MATERIALIZED_VIEW')
ORDER BY CASE table_schema WHEN 'bronze' THEN 1 WHEN 'silver' THEN 2 ELSE 3 END,
         table_name;
```

## Capture the answers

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

## Optional evidence

| File | What to show |
| --- | --- |
| `06-job.png` | Both Lakeflow tasks succeeded in the same run. |
| `07-dashboard.png` | Clear filters and hide the editing panel. Use two images if the dashboard scrolls. |
| `08-deployment.png` | Show a successful bundle deployment log if available. A bundle summary identifies the deployed resources. |
| `09-grants.png` | Show the analyst group's catalog and Gold grants. |
| `10-rerun.png` | Show the ingestion summary for an unchanged rerun. The development example skipped 13 resources with zero failures. |

## Save and attach

1. On macOS, press **Shift + Command + 4** and drag around the relevant area. Leave out browser tabs, email addresses, personal workspace paths and credentials.
2. Rename the PNG files using the names above. In GitHub, select the documentation branch, open `screenshots/` and choose **Add file → Upload files**. Commit the images to that branch.
3. Open the saved images to check readability. After merging, verify that the files appear in the submission branch. Attach the required images to the submission as well.
