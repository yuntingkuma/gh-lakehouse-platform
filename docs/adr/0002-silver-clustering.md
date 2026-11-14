# 2. Clustering key for `silver.events`

Status: Accepted
Date: 2026-11-13

## Context

`workspace.silver.events` holds one row per GH Archive event (`event_id`), with typed columns and `payload` kept as VARIANT. It is loaded by a Structured Streaming job that reads new versions of `bronze.events` and, in `foreachBatch`, deduplicates each batch and runs an insert-only `MERGE` on `event_id`.

Two kinds of reads hit this table:

- **Downstream queries.** The gold layer (Phase 2) will mostly ask time-bounded questions: event counts per day and type, activity in a date range, and later activity per repository. Almost every query will filter on a date.
- **The MERGE itself.** Every batch looks up its `event_id`s in silver. Without a hint about where those ids live, Delta has to consider every file of the table. Once loading runs hourly, each batch will add about one GH Archive hour (~50k events). So far batches have been larger: the first silver batch read 8 files across 4 dates.

GH Archive events never change: an `event_id` always has the same `created_at`. In bronze, no `id` has two different `created_at` values, and every event's UTC date matches the date in its source file name.

Liquid clustering keys must be columns with statistics (the first 32 columns by default), up to four of them. Databricks recommends the columns most used in filters, says that for tables under 10 TB extra keys can slow down single-column filters, and lets keys change later with `ALTER TABLE ... CLUSTER BY` without rewriting existing data.

## Options

**A. `event_date`**
- Matches the dominant filter (a day or a range of days), and gold will aggregate by day.
- Lets the MERGE add `t.event_date = s.event_date` to its `ON` clause, so it can skip dates the batch doesn't contain. Once loading runs hourly, a batch covers one hour, so one date. (Batches so far covered several dates, and at the current size no files are skipped yet; see Consequences.)
- One key keeps single-column date filters as fast as possible.

**B. `(event_date, event_type)`**
- Helps queries that filter on both, such as "PushEvents on a given day".
- `event_type` has only ~16 values, and type-only queries are rarer than date queries. A second key can slow date-only filters on a table this size.

**C. `event_id`**
- It's the MERGE key, but no downstream query filters on it. That alone rules it out.
- Every hour except one outlier (`2026-10-31-22`, a short file with only the lower range) has ids in two ranges about 6.5–7 billion apart (for example ~16.2 and ~22.7 billion on 2026-10-01, ~17.7 and ~24.6 billion on 2026-10-20). Both ranges rise over time, but clustering by id would split each day's rows into two separate places, so a date filter would still touch both.

**D. `repo_id` / `repo_name`**
- Useful for "activity of one repository", which gold may need later.
- High cardinality, but no query pattern exists yet to justify it, and it does nothing for the MERGE.

**E. `CLUSTER BY AUTO`**
- Databricks picks keys from query history; predictive optimization is enabled in this workspace.
- There is no query history yet, and the docs say it may not pick keys for small or rarely queried tables.

**F. No clustering**
- Simplest, but the MERGE and date filters would scan every file as the table grows.

## Decision

We will cluster `silver.events` by `event_date` only, and the silver `MERGE` will match on `t.event_id = s.event_id AND t.event_date = s.event_date`. Date is the filter almost every query uses, and the same key gives the MERGE a way to skip dates the batch doesn't touch. A second key can be added later, once gold's real query patterns are known.

## Consequences

- **The date condition in the MERGE is only safe because `event_date` is deterministic.** It comes from the event's own UTC timestamp string, `to_date(substr(created_at, 1, 10))`. `date(to_timestamp(created_at))` would use the session time zone: `2026-10-01T20:00:00Z` becomes 2026-10-01 in UTC but 2026-10-02 in Asia/Tokyo. If two runs computed different dates for the same event, the `ON` clause would not match, and the insert-only MERGE would silently insert a duplicate. Any future change to how `event_date` is computed must keep it time-zone independent.
- The MERGE behaved correctly with the date condition in every idempotency test. After silver's checkpoint was deleted, it re-read all 543,589 deduplicated bronze rows and inserted 0, updated 0.
- **At the current size, clustering doesn't prune anything yet.** silver is 543,589 rows in 3 files (~109 MB), and every file spans all 5 dates (2026-10-01 to 2026-10-31). A query on `event_date = '2026-10-20'` read 3 files and pruned 0; a query on `event_type` read 3 and pruned 0 as well. `OPTIMIZE ... FULL` removed and added 0 files: splitting ~109 MB by date would only create small files. Pruning should appear once a single day's data is large enough to fill files on its own, which a full day of GH Archive (24 hourly files) will reach. Small test data shouldn't be used to judge the key.
- MERGE doesn't cluster on write. Clustering happens in `OPTIMIZE`, which predictive optimization runs on its own: silver versions 3–5 (`OPTIMIZE`, `LIQUID TAGGING`) were run by a service identity, not by the pipeline.
- Queries should filter on `event_date` directly. Filtering on an expression of `created_at`, or on dates computed in a non-UTC session, won't use the clustering and may also return the wrong day.
- Revisit when gold exists: add `event_type` or `repo_id` if its queries filter on them, or switch to `CLUSTER BY AUTO` once there is query history. Changing keys doesn't rewrite existing data; `OPTIMIZE ... FULL` re-clusters everything.
