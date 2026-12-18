# Engineering decisions and validation

## What counts as a trusted observation?

A BLS observation represents one series, year and period. Two details affected almost every downstream decision. The Current file overlaps the historical file, and the period field includes an annual average. Loading both files into the fact table or treating every period as a quarter would distort the results.

I profiled the [BLS directory](https://download.bls.gov/pub/time.series/pr/) using its [file layout](https://download.bls.gov/pub/time.series/pr/pr.txt), series descriptions and period lookup. All 46,280 Current records matched AllData on the business key, with zero conflicting values. I kept both files in raw storage and used AllData for the observations table. This is an assumption about the source that I would recheck when BLS changes its releases.

## Profiling and assumptions

I used the [BLS exploration notebook](exploration/03_bls_exploration.ipynb) and [population exploration notebook](exploration/04_population_exploration.ipynb) to establish a baseline. These figures describe the development snapshot. They are useful for investigating change, but a new release can legitimately differ.

| Source | Rows | Coverage | Finding and decision |
| --- | ---: | --- | --- |
| pr.data.0.Current | 46,280 | 1995–2026 | 337 series. No duplicate keys or blank values. Keep the file for reconciliation. |
| pr.data.1.AllData | 92,449 | 1947–2026 | Same 337 series plus 46,169 additional observations. No duplicate keys or blank values. Use this file once for the full history. |
| pr.period and pr.footnote | 5 periods and 1 flag | Q01–Q05 and R | Keep all periods in Silver. Only Q01–Q04 qualify for quarterly sums. Preserve the 4,399 observations marked revised. |
| Data USA | 11 | 2013–2024 except 2020 | The response matched the API total. No duplicate nation-year keys, nulls, fractional counts or nonpositive counts. Preserve the gap. |

**Reading a series.** A series fixes what is measured, for whom and in what units. For example, `PRS30006032` describes hours worked by all manufacturing workers, seasonally adjusted, expressed as a change from the previous quarter. A row adds a year, period and value. A negative value here indicates a decline in hours. Requiring every BLS value to be positive would discard real observations.

**Quarter coverage.** Of 337 series, 283 reported quarterly observations and 54 reported only annual averages. Across the quarterly series, 17,879 series-year pairs contained four quarters and 362 contained three. Q01 was absent for 49 series in 1947 and 30 in 1987. Q04 was absent for 283 in 2026. When investigating gaps, compare with each series' start and end periods in `pr.series` before declaring a missing observation an error.

**Decisions to confirm with the analyst.** This delivery uses the latest published snapshot and lets partial years compete because the brief's example sums available quarters. If the analyst needs four comparable quarters, exclude incomplete years before ranking. If they need results as known on a historical date, retain a release-by-release mapping of input versions. The current manifest alone cannot reconstruct that history.

## How a run works

The [Lakeflow job](resources/job.yml) separates network requests from Spark transformations. This keeps downloads and audit writes out of declarative dataset definitions. The second task starts only after ingestion succeeds. The [pipeline](resources/pipeline.yml) manages dependencies across Bronze, Silver and Gold. One concurrent job run limits competing manifest updates.

### Ingestion challenges and mitigations

The [ingestion notebook](ingestion/run_ingestion.ipynb) validates the contact, operational tables and Volume access before fetching data. It discovers all BLS files, including documentation and contacts. Only the downstream dependency check names the nine files the model requires. New files land automatically, while new formats need an explicit parsing decision.

| Challenge | How the implementation handles it |
| --- | --- |
| BLS access restrictions and rate limits | The [HTTP client](ingestion/http_client.py) includes a contact in the User-Agent per the [BLS policy](https://www.bls.gov/bls/pss.htm). GET requests use a 60-second timeout and up to three retries with backoff for 429 and selected 5xx responses. The client respects Retry-After. A 403 requires investigating access. These retries apply to HTTP requests. |
| Repeated downloads | In my BLS test, the ETag request returned 200 with the full file. Sending If-Modified-Since with the saved Last-Modified value returned 304 and zero body bytes. [BLS ingestion](ingestion/bls_ingestion.py) only sends this condition for an active file that still exists locally. A missing copy triggers a fresh download. |
| Revisions under the same filename | I compare SHA-256 hashes of downloaded bytes. The [storage helper](ingestion/storage.py) writes to `/Volumes/<catalog>/raw/landing/<source>/<hash>/<filename>` and verifies the saved bytes. Dates are easier to browse, but two revisions can arrive on one day. Hashes distinguish them and let identical content reuse an existing path. The audit preserves timing. |
| A file disappears from the listing | An empty listing fails discovery. After successful BLS downloads or skips, the notebook checks missing URLs directly. Only 404 or 410 deactivates a resource. Access or network errors preserve its prior state. A failed request or missing required input blocks the pipeline. I tested deactivation with `pr.contacts` and later verified all 12 BLS files were active. |
| Incomplete population response | [Data USA ingestion](ingestion/population_ingestion.py) rejects empty data or a count that differs from the reported total. The [API](https://datausa.io/about/api/) returned 11 ACS 1-year estimates from Census table B01003. The client fetches the JSON before comparing hashes, so a skipped write can still incur network transfer. |

### What happens on a rerun?

The [Delta manifest](ingestion/manifest.py) keeps one current row per source system and URL. The audit records individual attempts, outcomes and bytes downloaded. On an unchanged rerun, all 13 resources were skipped. For a BLS 304, only `last_checked_at` and `run_id` change in the manifest. The active hash, path and ingestion timestamps stay the same.

The notebook merges manifest records and appends the audit before checking the failure count and required inputs. Those writes are separate transactions. If one request fails, other files may already have advanced. Resolve the failure and rerun ingestion before starting transformations. Running the pipeline directly in this situation could mix releases.

A successful download does not prove that Gold refreshed. If the pipeline fails after landing, its failure leaves the committed manifest in place. After fixing the cause, I would repair the failed pipeline task if the inputs are still appropriate. A normal refresh keeps Bronze checkpoints. Rerunning the whole job checks the sources again and can pick up a newer release.

### Why Silver uses the manifest

Auto Loader tracks which paths Bronze has processed. Silver needs to know which version the provider currently publishes. The [Silver model](pipelines/dataquest_medallion_pipeline/transformations/silver.py) filters the manifest by source and active status, then uses a left semi join on filename and hash. A check timestamp or run ID change alone leaves the selected business rows unchanged.

Two examples illustrate why the distinction matters.

- **A quarter disappears.** Suppose a replacement AllData file omits Q03. Ranking Bronze rows by ingestion time within each series, year and period would still give the old Q03 row rank 1. Selecting the active file excludes it. This assumes a complete replacement snapshot. An incremental feed would need explicit update and deletion rules.
- **An earlier version returns.** If the source changes from A to B and back to A, and the download detects the reversion, the manifest points back to A. With the original path, Bronze rows and checkpoint retained, Silver can reuse A without another Bronze append. The most recent Bronze ingestion timestamp would still point to B.

### Modeling and quality

The diagram shows the Silver inputs each Gold view reads. The footnote lookup is available for interpreting revisions in Silver. None of the three questions requires joining it.

```mermaid
flowchart TD
    obs["fact_bls_observations · series, year, period"]
    series["dim_series · one current label per series"]
    period["dim_period · one row per period"]
    pop["fact_population · nation and year"]
    pop --> stats["1 · Population statistics"]
    period --> best["2 · Best year by series"]
    series --> best
    obs --> best
    series --> hours["3 · Q1 hours and population"]
    obs --> hours
    pop -->|Left join by year for the US| hours
    classDef result fill:#e2f5ec,stroke:#238462,color:#10392d
    class stats,best,hours result
```

**Bronze** uses Auto Loader to read immutable file versions into ten streaming tables. File identity lets downstream logic distinguish revisions. Explicit schemas and required-key checks catch parsing problems early. The seven [reference loaders](pipelines/dataquest_medallion_pipeline/transformations/bronze_reference.py) also check rescued data. These checks cannot establish that the provider supplied every expected row.

**Silver** enriches series with sector, measure, duration, worker class and seasonal adjustment. AUTO CDC FROM SNAPSHOT maintains the latest description per series using SCD Type 1. Analysts need the current label for historical observations. A request to reproduce labels as originally published would justify Type 2 history.

Period and footnote lookups preserve the meaning of Q05 and the revision flag R. The observation fact uses the BLS key above. The population fact uses nation and year. Silver casts signed BLS values to `DECIMAL(18,6)` and accepts positive whole population counts as `BIGINT`. It checks that the series snapshot is nonempty and unique. Duplicate fact keys fail validation. Left joins to series and period retain unmatched observations so a rule can flag them instead of silently losing rows. A failed expectation can stop the affected update. Independent flows may already have completed, so a failed run warrants review before results are distributed.

**Gold** uses Spark SQL materialized views because the joins, ranking and aggregation are straightforward for a SQL reviewer to follow. I implemented all three calculations separately with the PySpark DataFrame API in [test 05](tests/05_gold_pyspark_validation.ipynb). Comparing both directions with `exceptAll` catches missing rows, extra rows and differences in duplicate counts without maintaining a second set of published results.

## Reading the results

1. **Population statistics.** I used all six US estimates from 2013 through 2018 inclusive. The six years are the entire requested interval, so I chose `STDDEV_POP`. The mean was 322,069,808 and the standard deviation was 3,796,119.94 people. The expectation checks both row count and distinct years.
2. **Best year.** I summed available quarters Q01–Q04, excluded the Q05 annual average and used the earliest year to break ties. A partial year can win, especially for series with negative values. I retained the quarter count and status so readers can see that limitation. Of 337 series, 282 had a complete winning year and one had a partial winner (PRS32006212, 1987, three quarters totaling 18.7). The other 54 had only annual observations and retain a null best year. For percentages, the sum is a ranking score and should never be interpreted as compounded annual growth.
3. **Manufacturing hours.** [PRS30006032](https://fred.stlouisfed.org/series/PRS30006032) reports the annualized percentage change in seasonally adjusted manufacturing hours worked. Q01 compares the first quarter with the preceding year's fourth quarter. I kept Q01 observations and left joined US population on year. This preserved all 39 years from 1988 through 2026. Eleven matched. The source had no 2020 estimate, so the dashboard shows a gap and the table displays N/A for unavailable population.

These figures describe the tested snapshot. Silver had 92,449 distinct observations, including 72,602 quarterly and 19,847 annual records, with no missing series or period matches. I used rerun comparisons to check stability rather than enforcing these counts on future releases.

## Deployment and access

The [bundle](databricks.yml) passes one catalog to ingestion and pipeline configuration. Schema names stay fixed. I bound the existing UI resources to the development bundle, reviewed the plan, deployed and ran the job successfully. A subsequent plan still reported workspace parent-path differences for both resources. The [runbook](README.md) covers new installations and existing resources. Deployment is manual through the CLI. The dashboard was built separately in the Databricks UI.

The analyst group has USE CATALOG, USE SCHEMA on Gold and schema-level SELECT. This covers future Gold datasets too, so Gold should contain only analyst-approved outputs. I verified the group grants with SHOW GRANTS. A separate non-admin identity should also test effective permissions, including inherited access, before production use.

## What I would change for production

- **Catch incomplete snapshots before activation.** A valid checksum can still describe a truncated source file. Compare headers, row counts and series coverage with the previous release. Hold suspicious drops for review before changing the active hash. Recheck Current against AllData and add pagination if the population API starts splitting results.
- **Detect missed revisions.** If BLS reuses an older modification timestamp, a conditional request can miss changed bytes. Periodically download without the condition and compare hashes, or use a reliable provider version ID or checksum when available.
- **Bound memory and I/O.** The tested BLS files totaled about 5.9 MB. The current client buffers each response, and storage verification rereads the file. SHA-256 work grows linearly with bytes per pass. For large files, stream chunks into a temporary file while hashing, verify it, then publish under the final hash. This bounds memory while still reading every byte.
- **Control refresh costs.** An unchanged result can still require downstream computation after a manifest update. Measure refresh costs first. If material, keep routine check timestamps in the audit and update the manifest only when source state changes.
- **Support exact replay.** Agree on a retention period for raw versions and Bronze history. If a failed run must reproduce the exact inputs, record the complete set of active hashes per run. Monitor freshness and rejected rows alongside job failure alerts.
- Use a dedicated run identity, environment-specific targets, a monitored contact address and CI checks before promotion. Restrict direct job and pipeline edits to prevent configuration drift.

## AI usage

I profiled the source data, chose the project structure and made the final decisions about how to model the Bronze, Silver and Gold layers. I used ChatGPT and Codex to interpret the BLS data dictionary, compare design options and draft code. This included the HTTP retry logic, conditional requests, checksum-based file handling, PySpark and Spark SQL transformations, and validation notebooks.

I checked those suggestions against the data. For example, I compared all 46,280 Current records with AllData before choosing one source for the observation fact. I also tested both HTTP validators. The Last-Modified check returned 304 with zero downloaded bytes, which informed my choice for repeat BLS requests. I reran the pipeline to check that Silver results stayed stable and compared the PySpark results with all three SQL Gold views.

I created the two-task Lakeflow job in the Databricks UI. AI helped draft the bundle YAML and troubleshoot deployment. I reviewed the deployment plan, bound the existing job and pipeline, deployed the bundle and confirmed that the end-to-end run succeeded. I also used AI to draft code comments and documentation, and Genie to refine the dashboard in the Databricks UI.

Codex helped prepare the handover diagrams and checked the implementation with simulated HTTP responses, temporary files and small SQL examples covering ties, partial years and missing population. Those local checks exercise specific cases. The workspace runs above tested the integrated workflow.

## Retrospective

The hardest decision was how to handle incomplete series. A filter requiring four quarters would have silently changed the winning year for one series, and an inner join would have hidden 54 annual-only series. Profiling the missing periods made those consequences visible. Keeping the full series list and showing the status lets an analyst decide whether a partial year is useful.

