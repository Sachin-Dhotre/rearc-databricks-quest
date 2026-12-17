# Engineering decisions and validation

## What counts as a trusted observation?

A BLS observation represents one series, year and period. Two details affected almost every downstream decision. The Current file overlaps the historical file, and the period field includes an annual average. Loading both files into the fact table or treating every period as a quarter would inflate the results.

I profiled the [BLS directory](https://download.bls.gov/pub/time.series/pr/) using its [file layout](https://download.bls.gov/pub/time.series/pr/pr.txt), series descriptions and period lookup. All 46,280 Current records matched AllData on the business key, with zero conflicting values. I kept both files in raw storage and used AllData for the observations table. This is an assumption about the source that I would recheck when BLS changes its releases.

## How a run works

The [Lakeflow job](resources/job.yml) separates network requests from Spark transformations. This keeps downloads and audit writes out of declarative dataset definitions. The second task starts only after ingestion succeeds. The [pipeline](resources/pipeline.yml) manages dependencies across Bronze, Silver and Gold. One concurrent job run limits competing manifest updates.

### Landing and recovery

- The [ingestion notebook](ingestion/run_ingestion.ipynb) discovers files from the directory listing, including documentation and contact files. A separate required-file check protects the nine BLS inputs the model understands. New files land without a code change. A new analytical format needs a parser before analysts can use it.
- BLS requests identify a contact in the User-Agent, following the [BLS access policy](https://www.bls.gov/bls/pss.htm). In testing, the ETag request returned HTTP 200 with the full file. Using Last-Modified with If-Modified-Since returned 304 and zero body bytes. The client retries transient errors.
- The landing path includes the source and SHA-256 hash under `/Volumes/<catalog>/raw/landing`. Changed bytes get a new path. The Delta manifest tracks the active version per source and URL. The audit records run outcomes and bytes downloaded. On an unchanged rerun, all 13 resources were skipped. Data USA can still transfer its JSON body before the hash comparison.
- If a known URL disappears from the listing, a direct check must confirm HTTP 404 or 410 before deactivation. Access or network failures preserve the prior state. A missing required input blocks the pipeline. I tested deactivation with `pr.contacts` and confirmed that all 12 BLS resources were active again afterward.
- The [Data USA API](https://datausa.io/about/api/) returns annual US estimates from the Census Bureau's ACS 1-year table B01003. The response had 11 records and matched the reported total. This implementation checks completeness of a single response. A larger paginated feed would need explicit page retrieval.

### Modeling and quality

**Bronze** uses Auto Loader to read immutable file versions into ten streaming tables. File identity lets downstream logic distinguish revisions. Parsing and key expectations catch malformed inputs early.

**Silver** uses a left semi join on file name and hash against active manifest entries. This selects the current snapshot without duplicating Bronze rows. The distinction matters when a revision replaces an entire file and drops observations.

The [Silver model](pipelines/dataquest_medallion_pipeline/transformations/silver.py) enriches series with sector, measure, duration, worker class and seasonal adjustment. AUTO CDC FROM SNAPSHOT maintains the latest description per series using SCD Type 1. Analysts need the current label for historical observations. A request to reproduce labels as originally published would justify Type 2 history.

Period and footnote lookups preserve the meaning of Q05 and the revision flag R. The observation fact uses the BLS key above. The population fact uses nation and year. Checks cover typing, required keys, duplicate keys and reference matches. A failed expectation can stop the affected update. Independent flows may already have completed, so a failed run warrants review before results are distributed.

**Gold** uses Spark SQL materialized views because the joins, ranking and aggregation are straightforward for a SQL reviewer to follow. I implemented all three calculations separately with the PySpark DataFrame API in [test 05](tests/05_gold_pyspark_validation.ipynb). Comparing both directions with `exceptAll` catches missing rows, extra rows and differences in duplicate counts without maintaining a second set of published results.

## Reading the results

1. **Population statistics.** I used all six US estimates from 2013 through 2018 inclusive. The six years are the entire requested interval, so I chose `STDDEV_POP`. The mean was 322,069,808 and the standard deviation was 3,796,119.94 people. The expectation checks both row count and distinct years.
2. **Best year.** I summed available quarters Q01–Q04, excluded the Q05 annual average and used the earliest year to break ties. A partial year can win, especially for series with negative values. I retained the quarter count and status so readers can see that limitation. Of 337 series, 282 had a complete winning year and one had a partial winner (PRS32006212, 1987, three quarters totaling 18.7). The other 54 had only annual observations and retain a null best year. For percentages, the sum is a ranking score and should never be interpreted as compounded annual growth.
3. **Manufacturing hours.** PRS30006032 measures seasonally adjusted manufacturing hours worked as a percentage change from the previous quarter. I kept Q01 observations and left joined US population on year. This preserved all 39 years from 1988 through 2026. Eleven matched. The source had no 2020 estimate, so the dashboard shows a gap and the table displays N/A for unavailable population.

These figures describe the tested snapshot. Silver had 92,449 distinct observations, including 72,602 quarterly and 19,847 annual records, with no missing series or period matches. I used rerun comparisons to check stability rather than enforcing these counts on future releases.

## Deployment and access

The [bundle](databricks.yml) passes one catalog to ingestion and pipeline configuration. Schema names stay fixed. I bound the existing UI resources to the development bundle, reviewed the plan, deployed and ran the job successfully. A subsequent plan still reported workspace parent-path differences for both resources. The [runbook](README.md) covers new installations and existing resources. Deployment is manual through the CLI. The dashboard was built separately in the Databricks UI.

The analyst group has USE CATALOG, USE SCHEMA on Gold and schema-level SELECT. This covers future Gold datasets too, so Gold should contain only analyst-approved outputs. I verified the group grants with SHOW GRANTS. A separate non-admin identity should also test effective permissions, including inherited access, before production use.

## What I would change for production

- Monitor freshness, rejected rows and changes in source coverage alongside the job failure email. Recheck the Current versus AllData overlap automatically.
- Retain raw versions for an agreed replay period and monitor storage growth. At this scale, recomputing a small aggregate is reasonable. I would measure refresh cost before adding more incremental logic.
- Use a dedicated run identity, environment-specific targets, a monitored contact address and CI checks before promotion. Restrict direct job and pipeline edits to prevent configuration drift.

## AI usage

I profiled the source data, chose the project structure and made the final decisions about how to model the Bronze, Silver and Gold layers. I used ChatGPT and Codex to interpret the BLS data dictionary, compare design options and draft code. This included the HTTP retry logic, conditional requests, checksum-based file handling, PySpark and Spark SQL transformations, and validation notebooks.

I checked those suggestions against the data. For example, I compared all 46,280 Current records with AllData before choosing one source for the observation fact. I also tested both HTTP validators. The Last-Modified check returned 304 with zero downloaded bytes, which informed my choice for repeat BLS requests. I reran the pipeline to check that Silver results stayed stable and compared the PySpark results with all three SQL Gold views.

I created the two-task Lakeflow job in the Databricks UI. AI helped draft the bundle YAML and troubleshoot deployment. I reviewed the deployment plan, bound the existing job and pipeline, deployed the bundle and confirmed that the end-to-end run succeeded. I also used AI to draft code comments and documentation, and Genie to refine the dashboard in the Databricks UI.

## Retrospective

The hardest decision was how to handle incomplete series. A filter requiring four quarters would have silently changed the winning year for one series, and an inner join would have hidden 54 annual-only series. Profiling the missing periods made those consequences visible. Keeping the full series list and showing the status lets an analyst decide whether a partial year is useful.
