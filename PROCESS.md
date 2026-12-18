# How I built and checked the data

[Run the project](README.md) · [Source profiling](#source-profiling) · [File revisions](#file-revisions) · [Data quality](#data-quality) · [Business rules](#business-rules) · [Production priorities](#production-priorities) · [AI usage](#ai-usage)

The analyst needs one answer per series, a way to see gaps and a reliable refresh when a provider corrects a file. Three decisions shaped the design.

| Decision | Why it matters |
| --- | --- |
| Keep all BLS files and use AllData for observations | The Current file repeats 46,280 historical rows. Combining both would double-count them. |
| Keep old file versions and select the active one | A corrected release can remove a quarter or restore an earlier file. |
| Show incomplete coverage | Analysts can see which series have no quarterly data and which years lack population estimates. |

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

| Year | Missing quarter | Affected series |
| --- | --- | ---: |
| 1947 | Q01 | 49 |
| 1987 | Q01 | 30 |
| 2026 | Q04 | 283 |

Check the start and end periods in `pr.series` before treating a gap as an error. These counts describe the tested release. A future release can legitimately differ.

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

### Which task should I rerun?

**Ingestion failed.** The notebook merges manifest records and appends the audit in separate transactions before checking failures and required files. Some files may already have advanced. Fix the error and rerun the full job. Starting the pipeline alone could mix releases.

**Pipeline failed after ingestion.** The manifest stays committed. If the saved inputs are still appropriate, correct the issue and repair the pipeline task. A normal refresh keeps Bronze checkpoints. A full job rerun checks the sources again and may pick up a newer release.

## Data quality

| Layer | What it does | What it checks |
| --- | --- | --- |
| Bronze | Auto Loader reads immutable versions into ten streaming tables and retains file identity. | Explicit schemas and required keys. The seven [reference loaders](pipelines/dataquest_medallion_pipeline/transformations/bronze_reference.py) also check rescued data. |
| Silver | Builds three dimensions and two facts. BLS values use signed `DECIMAL(18,6)`. Population uses `BIGINT`. | Nonempty, unique series snapshot. Unique fact keys, positive whole population counts and matching series and periods. Left joins expose unknown codes for rejection. |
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

I chose SQL so reviewers can follow the joins, ranking and aggregates directly. [Gold validation](tests/05_gold_pyspark_validation.ipynb) implements all three answers independently in PySpark. Running `exceptAll` both ways catches missing rows, extra rows and duplicate-count differences. This keeps a single published result for each question.

## Business rules

### 1. US population

I used `STDDEV_POP` because the six estimates cover the entire requested interval, 2013–2018. The mean was **322,069,808** people and the standard deviation was **3,796,119.94**.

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

## Deployment and access

The [bundle](databricks.yml) passes the same catalog to ingestion and the pipeline. Schema names stay fixed. I bound the existing UI resources, reviewed the plan, deployed through the CLI and ran the job successfully. A later plan still showed workspace parent-path differences for both resources. The [runbook](README.md) covers fresh installation and binding. I built the dashboard separately in the UI.

I verified that `dataquest_analysts` had `USE CATALOG` plus `USE SCHEMA` and `SELECT` on Gold with `SHOW GRANTS`. Schema-level SELECT covers future Gold datasets too. Keep Gold limited to approved data and test inherited permissions with a non-admin analyst before rollout.

## Production priorities

These are proposed improvements. The first priority is preventing incomplete releases from reaching analysts.

| Risk | Next step |
| --- | --- |
| A shortened file passes its checksum | Compare headers, counts and series coverage before activation. Hold unexplained drops, recheck Current against AllData and add API pagination if needed. |
| A reused modification timestamp hides a revision | Periodically fetch unconditionally and compare hashes, or use a reliable provider version or checksum. |
| Larger files strain memory | BLS totaled about 5.9 MB. The client buffers responses and rereads saved files. Hashing costs grow linearly per pass. Stream chunks to temporary storage while hashing, verify and publish under the final hash. |
| Unchanged inputs still trigger computation | Measure refresh costs. If material, keep routine check times in the audit and update the manifest only on state changes. |
| Exact replay is required | Agree on retention for raw files and Bronze. Save the full set of active hashes per release. The current manifest alone cannot reproduce every historical run. |
| Operational ownership changes | Use a dedicated run identity, monitored contact, separate targets and CI checks. Restrict direct edits and monitor freshness and rejected rows alongside failure alerts. |

## AI usage

I profiled the sources, chose the structure and made the modeling decisions. ChatGPT and Codex helped interpret BLS documentation, compare designs and draft HTTP retries, conditional requests, checksum handling, Spark SQL, PySpark, tests, comments and documentation.

I checked the suggestions against the data. I compared all 46,280 Current rows with AllData, tested both HTTP validators, checked Silver stability on reruns and compared each SQL answer with PySpark. Silver had 92,449 unique observations and no missing series or period matches.

I created the two-task job in the UI. AI helped draft bundle YAML and troubleshoot deployment. I reviewed, bound, deployed and ran the resources. Genie helped refine the dashboard. Codex also drafted diagrams and tested isolated cases with simulated HTTP responses, temporary files and sample SQL rows for ties, partial years and missing population.

## Retrospective

The hardest decision was how to handle incomplete series. A filter requiring four quarters would have silently changed the winning year for one series, and an inner join would have hidden 54 annual-only series. Profiling the missing periods made those consequences visible. Keeping the full series list and showing the status lets an analyst decide whether a partial year is useful.
