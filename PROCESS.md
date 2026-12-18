# How I built and checked the data

[Run the project](README.md) · [Source profiling](#source-profiling) · [Design decisions](#design-decisions) · [File revisions](#file-revisions) · [Data quality](#data-quality) · [Business rules](#business-rules) · [Operations](#operations) · [Production priorities](#production-priorities) · [AI usage](#ai-usage)

## Client requirements

Analysts need a complete series list, clear explanations for missing values and a safe way to refresh corrected data. I treated the three Gold views as the deliverable. The dashboard lets users explore the same results without SQL.

I used three acceptance checks. Every series must have a label and an understandable outcome. Missing population must leave the corresponding manufacturing observation intact. Repeating a run with unchanged sources must preserve the business results.

## Source profiling

I checked the [BLS directory](https://download.bls.gov/pub/time.series/pr/) against the [provider's file layout](https://download.bls.gov/pub/time.series/pr/pr.txt), series titles and period lookup. The [BLS](exploration/03_bls_exploration.ipynb) and [population](exploration/04_population_exploration.ipynb) notebooks record the exploration.

### What does one row mean?

A **series** defines the measure, sector, workers and units. For example, `PRS30006032` tracks the seasonally adjusted change in hours worked by all manufacturing workers. A negative change means hours fell.

An **observation** gives one value for a series, year and period. Those three fields form its business key. A population record has a different key, nation and year.

### What did the files contain?

| Source | Years | Rows | Checks |
| --- | --- | ---: | --- |
| `pr.data.0.Current` | 1995–2026 | 46,280 | 337 series, no duplicate keys or blank values |
| `pr.data.1.AllData` | 1947–2026 | 92,449 | 337 series, no duplicate keys or blank values |
| Data USA, Census ACS 1-year table B01003 | 2013–2024 except 2020 | 11 | Matched the API total. Unique nation-year keys and positive whole counts with no nulls. |

Every Current key matched AllData with zero conflicting values. AllData had **46,169 extra observations**. Recheck the overlap when BLS changes its releases.

Of the 92,449 observations, **72,602** were quarters and **19,847** were annual averages (`Q05`). The footnote `R` marked 4,399 revised observations.

### Where were quarters missing?

Of 337 series, 283 had quarterly data and 54 had only annual averages. Across quarterly series, 17,879 series-year pairs contained four quarters and 362 contained three.

<details>
<summary>Inspect the 362 three-quarter cases</summary>

| Year | Missing quarter | Affected series |
| --- | --- | ---: |
| 1947 | Q01 | 49 |
| 1987 | Q01 | 30 |
| 2026 | Q04 | 283 |

Check the start and end periods in `pr.series` before treating a gap as an error. These counts describe the tested release. A future release can legitimately differ.

</details>

## Design decisions

| Choice | Reason | Alternative and trade-off |
| --- | --- | --- |
| SHA-256 file paths | Reuse identical content and distinguish same-day revisions. | Date folders are easier to browse but need another identifier for multiple revisions. |
| Active manifest | Select the whole current snapshot, including removals. | Ranking rows by arrival can retain a deleted quarter. |
| Auto Loader for Bronze | Track files already processed across runs. | A batch scan is simple at this size but may reread historical files. |
| SCD Type 1 for series | Keep one current description per series through managed snapshot updates. | A materialized view could also serve this small lookup. Type 2 adds history if original labels become necessary. |
| SQL materialized views for Gold | Make ranking and joins easy to review and let Databricks manage refreshes. | Custom Delta merges offer more control but require explicit update and deletion logic. |
| Two dependent job tasks | Keep HTTP calls outside Spark dataset definitions and allow separate recovery. | One task reduces configuration but couples retries. |
| Catalog per environment | Keep schema names stable when deploying the same code elsewhere. | A fixed catalog saves a parameter but requires code edits for another environment. |

## File revisions

The [Lakeflow job](resources/job.yml) allows one run at a time to limit competing writes. The [ingestion notebook](ingestion/run_ingestion.ipynb) handles network calls, files and audit writes. Only a successful first task starts the [Spark Declarative Pipeline](resources/pipeline.yml).

### What changes on each run?

The [manifest](ingestion/manifest.py) keeps one row per source system and URL. Its active hash identifies the current file. The audit records each attempt, outcome and bytes downloaded. Auto Loader tracks which file paths Bronze has processed.

**Worked example** for one file containing a full replacement snapshot. The counts below are illustrative. Each letter represents different file contents.

| What the provider sends | Active version | Rows added to Bronze | Total in Bronze | Current rows in Silver |
| --- | --- | ---: | ---: | ---: |
| First release | A | 100 | 100 | 100 |
| Ten more rows | B | 110 | 210 | 110 |
| Smaller corrected file | C | 95 | 305 | 95 |
| No change | C | 0 | 305 | 95 |
| Restores the first release | A | 0 | 305 | 100 |

[Silver](pipelines/dataquest_medallion_pipeline/transformations/silver.py) uses a left semi join. It keeps Bronze rows whose filename and hash match an active manifest entry for that source.

- **Why not take the latest row per key?** If C omits Q03, the older Q03 would still rank first for that key. Selecting the whole active file removes it. An incremental feed would need explicit update and deletion rules.
- **Why can A return without another append?** Once the client detects the reversion, Silver can select A again if its file, Bronze rows and checkpoint remain available. The latest Bronze timestamp would still point to C.

On the actual unchanged run, all 13 resources skipped a new write. A BLS 304 updates only `last_checked_at` and `run_id` in the manifest. The active path, hash and ingestion timestamps stay the same.

### How ingestion handles source changes

The notebook checks the contact, operational tables and Volume access. It discovers the full BLS listing, including documentation and contacts. Only the dependency check names the nine files the model requires. New files land automatically. New formats still need a parsing decision.

<details>
<summary>See the five checks for HTTP errors, unchanged files, revisions, removals and incomplete responses</summary>

| Situation | Current behavior |
| --- | --- |
| Access blocked or rate limited | The [HTTP client](ingestion/http_client.py) includes a contact in the User-Agent under the [BLS policy](https://www.bls.gov/bls/pss.htm). GET requests use a 60-second timeout, up to three retries with backoff for 429 and selected 5xx responses, and respect Retry-After. Investigate a 403. |
| BLS file unchanged | In my test, ETag returned 200 with the full file. `If-Modified-Since` returned 304 with zero body bytes. [BLS ingestion](ingestion/bls_ingestion.py) uses the saved Last-Modified value only for an active file still present in storage. A missing copy triggers a download. |
| Same filename, different contents | The [storage helper](ingestion/storage.py) hashes all downloaded bytes with SHA-256 and verifies the saved copy. Two revisions on the same date can have different hashes. Identical content reuses the existing path. The audit records when it arrived. |
| File disappears | An empty listing fails discovery. After successful downloads or skips, ingestion checks missing URLs directly. Only 404 or 410 deactivates a file. Network or access errors preserve prior state. I tested removal with `pr.contacts` and confirmed all 12 files were active afterward. |
| Incomplete population response | [Data USA ingestion](ingestion/population_ingestion.py) rejects an empty response dataset or a count different from the [API](https://datausa.io/about/api/) total. It downloads JSON before comparing hashes, so skipping a write can still use bandwidth. |

Raw files use `/Volumes/<catalog>/raw/landing/<source>/<hash>/<filename>`.

</details>

## Data quality

| Layer | What it does | What it checks |
| --- | --- | --- |
| Bronze | Auto Loader reads immutable versions into ten streaming tables and retains file identity. | Explicit schemas and required keys. The seven [reference loaders](pipelines/dataquest_medallion_pipeline/transformations/bronze_reference.py) also check rescued data. |
| Silver | Builds three dimensions and two facts. BLS values use signed `DECIMAL(18,6)`. Population uses `BIGINT`. | The pipeline requires a nonempty snapshot with unique series IDs, unique fact keys and positive whole population counts. It rejects observations with unknown series or periods. The [manual Silver check](tests/04_silver_validation.ipynb) reports missing sector, measure, duration, worker class and seasonality labels. |
| Gold | Publishes three Spark SQL materialized views. | Six distinct population years in six rows, meaningful series labels and non-null years and values in manufacturing rows. |

A failed expectation can stop an affected update. Other tables may already have refreshed. Check all three outputs before release. Valid rows alone cannot prove a source file was complete.

### How Silver feeds Gold

```mermaid
flowchart LR
    obs["fact_bls_observations"]
    series["dim_series"]
    period["dim_period"]
    pop["fact_population"]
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

`dim_series` combines sector, measure, duration, worker class and seasonal adjustment. AUTO CDC FROM SNAPSHOT applies SCD Type 1, so even older observations use the current label. Type 2 would preserve past labels if analysts needed them. `dim_period` distinguishes quarters from annual averages. `dim_footnote` explains revisions and is available separately.

The [PySpark alternative](tests/05_gold_pyspark_validation.ipynb) implements all three calculations independently. Comparing results both ways with `exceptAll` catches missing or extra rows and differing duplicate counts. Both versions could share a mistaken assumption, so I also checked coverage and edge cases against the source.

## Business rules

### 1. US population

The six annual estimates for 2013–2018 averaged **322,069,808** people. Gold uses `STDDEV_POP` because the six years cover the full requested interval. With a divisor of six, the standard deviation is **3,796,119.94**. For comparison, `STDDEV_SAMP` uses five as the divisor and gives **4,158,441.04**.

### 2. Best year for every series

I summed available Q01–Q04 values and excluded Q05. The brief's example uses available quarters, so partial years compete. The earliest year wins a tie. A left join from the full series list keeps annual-only series visible.

| Status | Series | Interpretation |
| --- | ---: | --- |
| `COMPLETE_YEAR` | 282 | Four quarters contributed to the winning sum. |
| `PARTIAL_YEAR` | 1 | PRS32006212 won in 1987 with three quarters totaling 18.7. |
| `NO_QUARTERLY_DATA` | 54 | No eligible year. The result stays null. |

Partial years can win more easily when values are negative. Confirm the comparison rule with the analyst. To require four quarters, filter **before ranking**. Filtering the finished view only hides partial winners. Sums of percentages are ranking scores and do not measure compounded annual growth.

### 3. Manufacturing hours and population

[PRS30006032](https://fred.stlouisfed.org/series/PRS30006032) reports an annualized percentage change. Q01 compares the first quarter with the previous year's fourth quarter.

I left joined US population by year. All **39** Q1 observations from 1988–2026 remain visible. Eleven matched. The dashboard shows a gap for 2020 and displays unavailable population as N/A.

## Operations

| Responsibility | Current practice |
| --- | --- |
| Run the workflow | Start `dataquest_end_to_end_job` on demand. Only one run can execute at a time. |
| Monitor the run | The configured contact gets failure emails. Inspect task logs, the ingestion audit and pipeline expectations. The printed ingestion UUID differs from the Lakeflow run ID. |
| Check freshness | Confirm the latest successful source check and both task outcomes. A newer manifest entry alone cannot establish that Gold refreshed. |
| Release results | Compare coverage and all three views with the previous successful release. Hold distribution if a discrepancy remains unexplained. |
| Schedule future runs | The job runs on demand. If analysts need a weekday refresh, agree on an owner, time and time zone, then add the schedule to [job.yml](resources/job.yml) and redeploy. Schedule the full job so ingestion runs first. A manifest trigger could restart the job after its own writes. |

### Recovery

Manifest updates and audit appends are separate transactions. The notebook checks failures and required files afterward. An unsuccessful ingestion can leave a mix of releases. Rerun ingestion before refreshing downstream tables in that case.

| Symptom | What to do |
| --- | --- |
| Ingestion failed | Check task logs, contact, Volume access and `ops.ingestion_audit` using the printed UUID. Early failures may have no audit entry. Fix the cause and rerun the job. |
| Required BLS file missing | Check the listing, direct URL and manifest. For a renamed or changed input, update the parser and dependency check together. Rerun ingestion first. |
| Pipeline expectation failed | Locate the rule, source and hash. If inputs are valid, fix the logic and repair the pipeline task. If inputs changed, rerun the job. Check all three views because independent tables can refresh separately. |
| Job succeeded but coverage fell | Hold publication. Compare hashes, row counts and missing periods with the prior release. Confirm the change or correct the input. A normal retry keeps checkpoints. |

Repairing the pipeline with unchanged inputs keeps Bronze checkpoints during a normal refresh. Rerunning the entire job checks the providers again and can pick up newer files.

### Repeat the tests

<details>
<summary>Run HTTP, storage, Silver and Gold checks</summary>

These checks are manual. Pipeline expectations run automatically.

- [HTTP](tests/01_http_client_test.ipynb) and [storage](tests/02_storage_test.ipynb) check conditional requests and file reuse. Provide a valid contact for HTTP requests.
- Run [Silver validation](tests/04_silver_validation.ipynb) through `before_run`. Rerun the job with unchanged sources. In the original session, run the final comparison cell. Expect five PASS results. Without the intervening run, the test compares the same snapshot with itself.
- Run [Gold validation](tests/05_gold_pyspark_validation.ipynb) against the same catalog. It compares all three SQL results with PySpark in both directions.

</details>

## Deployment and access

The [bundle](databricks.yml) passes the same catalog to ingestion and the pipeline. Schema names stay fixed. I bound the existing UI resources, reviewed the plan, deployed through the CLI and ran the job successfully. A later plan still showed workspace parent-path differences for both resources. The [runbook](README.md) covers fresh installation and binding. I built the dashboard separately in the UI.

I verified the analyst group's `USE CATALOG`, Gold `USE SCHEMA` and Gold `SELECT` grants with `SHOW GRANTS`. Schema-level SELECT also covers future Gold datasets. Keep Gold limited to approved outputs.

<details>
<summary>Set up analyst access and recreate the dashboard</summary>

1. Create the `dataquest_analysts` account group. A grant administrator can run [03_unity_catalog_governance](setup/03_unity_catalog_governance.ipynb). It targets `dataquest_dev` explicitly. Verify grants and test access as a non-admin analyst.
2. Add the three Gold views to the dashboard. Use two population counters and a searchable best-year table. Apply sector and measure filters only to that table.
3. Show a year-ordered detail table and separate trend charts for hours and population. Label the annualized rate and leave the 2020 gap visible. Manage dashboard sharing separately.

</details>

## Production priorities

These are proposed improvements. The first priority is preventing incomplete releases from reaching analysts.

| Risk | Next step |
| --- | --- |
| A shortened file passes its checksum | Compare headers, counts and series coverage before activation. Hold unexplained drops, recheck Current against AllData and add API pagination if needed. |
| A changed source schema misaligns fields | Compare headers and types with the expected layout. Isolate unexpected versions for review before activation. |
| A reused modification timestamp hides a revision | Periodically fetch unconditionally and compare hashes, or use a reliable provider version or checksum. |
| Larger files strain memory | BLS totaled about 5.9 MB. The client buffers responses and rereads saved files. Hashing costs grow linearly per pass. Stream chunks to temporary storage while hashing, verify and publish under the final hash. |
| A Silver or Gold refresh may recompute the full result even when ingestion skips every file | Measure refresh costs. If material, keep routine check times in the audit and update the manifest only on state changes. |
| Exact replay is required | Agree on retention for raw files and Bronze. Save the full set of active hashes per release. The current manifest alone cannot reproduce every historical run. |
| Operational ownership changes | Use a dedicated run identity, monitored contact, separate targets and CI checks. Restrict direct edits and monitor freshness and rejected rows alongside failure alerts. |

## AI usage

I profiled the sources, chose the structure and made the modeling decisions. ChatGPT and Codex helped interpret BLS documentation, compare designs and draft HTTP retries, conditional requests, checksum handling, Spark SQL, PySpark, tests, comments and documentation.

I checked the suggestions against the data. I compared all 46,280 Current rows with AllData, tested both HTTP validators, checked Silver stability on reruns and compared each SQL answer with PySpark. Silver had 92,449 unique observations and no missing series or period matches.

I created the two-task job in the UI. AI helped draft bundle YAML and troubleshoot deployment. I reviewed, bound, deployed and ran the resources. Genie helped refine the dashboard. Codex also drafted diagrams and tested isolated cases with simulated HTTP responses, temporary files and sample SQL rows for ties, partial years and missing population.

## Retrospective

The hardest decision was how to handle incomplete series. A filter requiring four quarters would have silently changed the winning year for one series, and an inner join would have hidden 54 annual-only series. Profiling the missing periods made those consequences visible. Keeping the full series list and showing the status lets an analyst decide whether a partial year is useful.
