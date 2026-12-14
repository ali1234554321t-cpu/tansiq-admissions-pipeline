# Tansiq: A University Admissions Pipeline on Databricks

An end-to-end data engineering project, built from scratch on Databricks Free Edition: simulated student applications arrive as daily files, get cleaned through a bronze, silver and gold pipeline, are allocated to colleges by score and preference, and end up in a star schema ready for dashboards.

> **All data is simulated.** No real student, score or college data is used. The allocation logic is a simplified version of how Egypt's university coordination office works, built to practice data engineering, not to reproduce the real system.

![Architecture](docs/architecture.png)

## The problem (a hypothetical brief)

Every year, families ask the same questions: which college will I get, and what will the cutoff be? Imagine the data arriving as daily files, with duplicates, impossible scores and broken college codes, and nobody able to see the whole picture: how full each college is, which areas lose out, how many students miss every choice. The job: build a reliable pipeline from raw files to trusted tables that analysts can query.

## What the pipeline does

| Step | Notebook | What it does | Why |
|---|---|---|---|
| 0 | `00_setup` | Creates `tansiq_bronze`, `tansiq_silver`, `tansiq_gold` schemas and a landing Volume | Places for each layer and for incoming files |
| 1 | `01_generate_data` | Generates 20,000 simulated students, 30 colleges and ranked preferences as 5 daily CSV drops, with deliberate dirty data | Real files arrive messy; the pipeline needs something to defend against |
| 2 | `02_bronze_ingest` | Auto Loader reads only new files into raw tables, all columns kept as text | Incremental loading, and bad values can never break ingestion |
| 3 | `03_silver_clean` | Latest submission wins, types fixed, invalid rows go to quarantine tables with a reason | Allocation needs trustworthy input |
| 4 | `04_allocation_gold` | Allocates students to colleges in rounds, then verifies against a one-by-one reference | Core business logic, proven correct |
| 5 | `05_model_star_schema` | Builds `dim_student`, `dim_college`, `dim_governorate`, `fact_admission`, then runs 6 quality checks | Easy SQL for analysts and BI tools |

A Databricks Job (`tansiq-daily-refresh`) runs notebooks 02 to 05 in order, each task waiting for the previous one to succeed.

### Data quality decisions (silver)

| Problem injected | Decision | Reason |
|---|---|---|
| Student submitted more than once | Latest submission wins, and only that submission's preference list counts | A new list replaces the old one |
| Score outside 0 to 410 | Quarantine | Cannot allocate on an impossible score |
| Missing governorate | Keep, label `Unknown` | Not a reason to deny a seat |
| Preference with a non-existent college code | Quarantine that row | The college does not exist |

### The allocation algorithm

Every college ranks students by total score (ties: lower student id first). The pipeline runs in rounds: each student proposes to their next choice, each college keeps its best students up to its number of seats and rejects the rest, and rejected students move to their next choice. It stops when nobody is rejected. Each round is materialized to a scratch table, which keeps the Spark plan small.

Because the allocation depends on who took seats before, it cannot be computed in one pass. To prove the rounds produce the right answer, the notebook also runs a simple reference (students in score order, each taking their first choice that still has a seat) and prints whether the two results match.

## Results from my run

| Stage | Result |
|---|---|
| Bronze | 30 colleges, 20,318 student rows, 142,312 preference rows |
| Silver | 318 duplicate submissions removed, 19,805 students kept, 195 quarantined, 194 with unknown governorate |
| Silver (preferences) | 137,374 kept, 2,707 quarantined (1,383 unknown college, 1,324 belonging to quarantined students) |
| Allocation | 16 rounds, 19,631 students placed, 174 unplaced, result matches the reference |
| Highest cutoffs | Computer Science and AI, Cairo about 394.7; Medicine, Cairo about 390.3 |
| Star schema | 30 colleges, 13 governorates, 19,805 students, 19,805 fact rows, 6 of 6 quality checks pass |

The quality checks: one fact row per student, no duplicate students, every admitted college exists in `dim_college`, every governorate exists in `dim_governorate`, placed students equal the sum of admitted per college, and no college is over its seats. If one fails, the notebook stops with an error instead of publishing bad numbers.

Cutoff values describe the simulated data only; they say nothing about real cutoffs.

## Data model

`fact_admission` has one row per student: result status, college, which choice number was granted, number of choices submitted, and submission day. It joins to `dim_student` (track, governorate, score band), `dim_college` (faculty, region, seats) and `dim_governorate` (broad area of Egypt). `college_cutoffs` holds the minimum admitted score and fill rate per college. Example queries for a dashboard are in `sql/dashboard_queries.sql`.

## How to run

1. Create a Databricks Free Edition workspace and import `notebooks/` into a folder.
2. Run `00_setup` and `01_generate_data` once (they use the `workspace` catalog and `/Volumes/workspace/tansiq_bronze/landing`).
3. Run `02` to `05` in order, or create a Job with four notebook tasks that depend on each other.
4. Optionally build a dashboard from the queries in `sql/`, or export the gold tables to CSV for Power BI.

## Simplifications and limitations

- The real coordination system has regions, quotas, institutes and tie-break rules; this version has none of those, and ties are broken by student id.
- Faculty eligibility by track (science, math, literary) is simplified, and governorates are grouped into four broad areas by me.
- Silver and gold tables are rebuilt from bronze on each run (overwrite), which is fine at this size; at larger scale this would become incremental with `MERGE`.
- The dashboard is still to do. The datasets and queries are ready.
- No automated tests beyond the in-pipeline data quality checks.

## Skills demonstrated

Medallion architecture, incremental ingestion with Auto Loader, data-quality rules with quarantine, deterministic deduplication, iterative algorithms in Spark with verification against a reference, dimensional modeling (star schema), fail-fast data quality checks, and job orchestration with task dependencies.

## About how this was built

I built this step by step with an AI assistant (Claude) as a pair-programming partner. I ran every notebook in Databricks, checked the outputs against expected numbers, and fixed the issues that came up.
