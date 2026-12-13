# 5. Event key: (event_id, event_date), because GH Archive reuses ids

Status: Accepted
Date: 2026-12-13

## Context

Until now everything after bronze treated `event_id` as unique:

- silver's `QUALIFY ROW_NUMBER() OVER (PARTITION BY id ...)` keeps one row per id in a batch
- silver's `MERGE` matches on `event_id AND event_date`, but the date was only there to skip other dates (ADR 0002)
- `fct_events` merges on `unique_key='event_id'` with `skip_matched_step=true`
- the `unique` tests on the silver source, `stg_events` and `fct_events`, and `assert_bronze_matches_silver`, all use `event_id`

On 2026-12-10 `dbt_build` failed. `source_unique_silver_events_event_id` and `assert_bronze_matches_silver` each found 34 ids with two rows in silver. dbt skipped everything downstream, so gold stopped at 2026-12-06. I paused the DAG and looked at the data.

Bronze had 6,982,401 rows and silver 6,982,352. 125 ids appear more than once in bronze:

- 47 ids (96 rows) are real duplicates. Same type, `created_at`, actor, repo and payload, in the same file. Silver keeps one of each, and that is the whole 49-row difference between bronze and silver.
- 78 ids (156 rows) are two different events with the same id, on two different dates. 44 are in `2026-10-01-5.json.gz` and again on 2026-12-08, and 34 are in `2026-10-02-5.json.gz` and again on 2026-12-09. The event type is different in every pair. Silver kept both, because they came in different batches and the MERGE key has the date.

To see why, I grouped each day's ids by billions. Every day has two ranges:

| Day | Lower range | Higher range |
|---|---|---|
| 2026-10-01, 10-02 | about 16.2B | 22.66B to 22.76B |
| 2026-10-19, 10-20 | about 17.6B | 24.54B to 24.59B |
| 2026-11-15 | 20.1B to 20.2B | 27.2B to 27.3B |
| 2026-12-08 | 22.61B to 22.75B | 29.5B |
| 2026-12-12 | 23.17B to 23.25B | none |

The lower range goes up about 140 million a day. On 2026-12-08 and 12-09 it got to the ids the higher range used on 2026-10-01 and 10-02. GitHub doesn't say how it assigns event ids, so I only know this from the data. If the lower range keeps going at the same speed, it gets to the 491,263 events of 2026-10-19 and 10-20 around 2026-12-21, and to the higher range's November ids after that.

I also found a problem that hadn't happened yet. If I reset silver and re-read all of bronze, two events with the same id could end up in the same batch, and the `QUALIFY` would drop one of them.

## Options

**A. `(event_id, event_date)`**

- The silver `MERGE` already uses it, so only the `QUALIFY` changes and silver doesn't need a rebuild. Bronze has 6,982,352 distinct `(id, date)` pairs, the same as silver's row count, and silver has no duplicates on this key.
- `event_date` is the clustering key of silver and `fct_events`, so the merges can still skip other dates.
- It assumes an id is never reused on the same UTC day. On every day so far the two ranges are billions apart.

**B. `(event_id, created_at)`**

- Stricter, two events would need the same id and the same second.
- It assumes a duplicated event always has the same `created_at`. All 47 real duplicates do.
- The `MERGE` would still need `event_date` to skip other dates, so the condition gets longer for a case I haven't seen.

**C. Keep `event_id` and move reused ids to a separate table**

- Someone has to look at that table, and it would grow every few weeks, with events that are valid.

## Decision

We will use `(event_id, event_date)` as the event key after bronze (option A):

- silver's `QUALIFY` partitions by `id, to_date(substr(created_at, 1, 10))`, the same expression as `event_date`, so it matches the `MERGE`
- `fct_events` uses `unique_key=['event_id', 'event_date']`. With `event_id` only and `skip_matched_step=true`, the 2026-12-08 event would match the 2026-10-01 row and get skipped with no error.
- the `unique` tests check `event_id || '|' || event_date`, and `assert_bronze_matches_silver` compares `(event_id, event_date)`

I tested it with the dev target. `fct_events` has 6,982,352 rows through 2026-12-12, the same as silver, and all 78 reused ids have two rows. All tests passed, with the usual `repo_id` warning, except `assert_manifest_matches_bronze`. It found the 25 files of 2026-12-10 and 12-11 whose manifests weren't uploaded yet, which is a different problem.

## Consequences

- `fct_events` has one row per `(event_id, event_date)`. A join on `event_id` alone can match two events.
- If an id is ever reused on the same UTC day, no test will catch it. The `QUALIFY` keeps one of the two events and bronze still has both, so `assert_manifest_matches_bronze` passes. `assert_bronze_matches_silver` compares distinct keys, so it counts the two events as one too, and the `unique` tests only see the row silver kept. To catch it I need a test that fails when one `(id, date)` in bronze has rows with different content. I haven't added it yet.
- `assert_silver_matches_fct_events` compares row counts per day, so it would have caught `fct_events` skipping a reused id. It didn't need a change.
- The rows already in silver are correct, so nothing was rebuilt. The `QUALIFY` change matters for new batches and for a replay of bronze.
- `dim_repo` and `dim_actor` order by `created_at, event_id`. Two rows with the same id are on different days, so the order is still the same every run.
- The Databricks Job runs the notebooks from main, so the silver change starts with the first run after the merge.
