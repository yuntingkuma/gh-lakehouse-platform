# Postmortem: upstream event type rename (failure drill)

Date: 2026-12-01
Type: Drill (a simulated incident; no real data was affected)
Status: Complete

## Summary

We simulated GitHub renaming `WatchEvent` to `StarEvent` by changing the type of the 5,479 WatchEvents of 2026-11-20 in a copy of silver, then triggered the `gh_lakehouse` DAG by hand against that copy, with dbt writing to dev. The source `accepted_values` test on `event_type` failed, every model downstream of silver was skipped, and one Slack alert arrived about 8 minutes after the trigger. The freshness check and the id reconciliation both passed: they can't see a wrong value. Of the six predictions that could be checked, five held exactly; the alert came as predicted, but 1–2 minutes earlier. The seventh, reasoned from the code, found a gap. If GitHub changed the *action* of WatchEvents instead of their type, no test would fail and star counts would quietly drop to zero.

## Impact

Actual: none. The breakage was in `workspace.silver_drill.events` (a `DEEP CLONE` of silver), and dbt ran with `--target dev`. After the drill, prod silver and `gold.fct_events` both still had 5,773,449 rows, prod held no `StarEvent`, and the latest versions of `dbt_yunting.fct_events` (v28) and `dbt_yunting.dim_repo` (v15) were still the ones from 2026-11-24.

If it were real: every model downstream of silver would be skipped on every daily run until the test is fixed. That covers `stg_events`, all four gold tables and `snap_repo`. Gold would stay at the last good day: no wrong numbers, but no new ones either. Bronze and silver would keep loading, since they don't depend on dbt.

## Timeline (UTC)

| time | event |
|---|---|
| 06:47:48 | `silver_drill.events` cloned from silver (5,773,449 rows) |
| 06:56:39 | Breakage: `UPDATE ... SET event_type = 'StarEvent' WHERE event_type = 'WatchEvent' AND event_date = '2026-11-20'` (5,479 rows) |
| 06:57:36 | Manual run triggered with `dbt_target = dev`, `silver_schema = silver_drill` |
| 06:58:59 | `download_upload` done (data interval 11/30: every file already uploaded, so all were skipped) |
| 07:00:04 | `bronze_silver` done (no new files) |
| 07:00:14 | `dbt_source_freshness`: PASS |
| 07:00:27 | `dbt_build` attempt 1 failed: `PASS=9 WARN=1 ERROR=1 SKIP=21 TOTAL=32` |
| 07:05:27 | `dbt_build` attempt 2 started (retry delay 5 minutes) |
| 07:05:43 | `dbt_build` attempt 2 failed, same result |
| 07:05 | Slack alert received |

## Detection

- **What caught it:** the source test `accepted_values` on `silver.events.event_type`: `Got 1 result, configured to fail if != 0`. It reports one row, `('StarEvent', 5479)`, not 5,479 rows, because the compiled test groups by value. It runs before any model, so nothing downstream was built from the bad rows.
- **How we were told:** `on_failure_callback` posted to Slack once, after `dbt_build`'s retry. The task log named the failing test, and the compiled SQL showed the unexpected value.
- **What didn't catch it, and why:**
  - `dbt source freshness` passed. It checks when silver was last loaded, not what was loaded.
  - `assert_bronze_matches_silver` passed. It compares event ids in both directions, and a renamed type changes no id.
  - The gold contracts never ran: their models were skipped.
- **How fast:** about 8 minutes from the trigger. That figure is only for the drill. In production the DAG runs once a day at 00:00 UTC, so a rename would be caught by the first daily run after it, up to about a day after the first renamed event arrives. Detection time is set by the schedule, not by the test.

## Root cause

Simulated cause: GitHub, the upstream we don't control, renamed an event type.

Contributing factors:
- The pipeline depends on exact `event_type` strings. `fct_repo_daily_activity` counts stars as `event_type = 'WatchEvent' AND action = 'started'`. A renamed type or action changes what gold computes without any error in the SQL.
- Silver keeps whatever GH Archive delivers (by design), so an upstream change reaches dbt unchanged.

Why it was stopped: `event_type` has an `accepted_values` test that fails on any value outside the 16 known types, and it runs on the source, before the models that use it.

Why the same kind of change would not be stopped: `payload.action` has no test anywhere. If WatchEvents arrived as `starred` instead of `started`, the `relevant` CTE in `fct_repo_daily_activity` would filter them out before counting. A repo with only stars would get no row, so the `stars + forks > 0` check wouldn't fire either. Every test would pass and star counts would drop to zero from that day on. This is reasoned from the code, not run.

## Response (if this were real)

1. Confirm the change is GitHub's and not a bug of ours. Check GitHub's changelog and event docs, and the raw file in the volume for the first hour with the new value.
2. Decide what `StarEvent` means for the model. Adding it to `accepted_values` alone would let the run pass with wrong numbers: `fct_repo_daily_activity` only counts `WatchEvent`, so stars would drop to zero from the rename on. The fix belongs in `stg_events`, mapping the new name (and its action) to the meaning gold already uses, plus the new name in the accepted list. Then add a unit test for the mapping.
3. Recover the skipped days. No backfill is needed: `fct_events` reads every silver row with `_silver_loaded_at` later than what it last merged, and the skipped runs merged nothing. So the first successful run picks up every day since the failure, and `fct_repo_daily_activity` recomputes those days in full. Check with `assert_silver_matches_fct_events` and `docs/queries/layer_counts.sql`.

## What went well

- The breakage stopped at the source test, before any model ran: 21 nodes skipped, nothing wrong written anywhere.
- The test failure named the bad value and its row count, so the cause was clear from the log alone.
- The DAG params (`dbt_target`, `silver_schema`) let the whole pipeline run end to end without touching prod. Scheduled runs still use the defaults (`prod`, `silver`), and `silver_schema` only accepts `^[a-z_][a-z0-9_]*$`, so a typed value can't change the bash command.
- Rerunning the upstream tasks was harmless: `download_upload` and `bronze_silver` ran on the real volumes and tables and changed nothing.
- Exactly one alert arrived, at the expected time.
- The written predictions were right on the failing test, the result count, the exact `PASS/WARN/ERROR/SKIP` numbers, freshness, the number of alerts and dev's history.

## What went wrong / where we got lucky

- **We got lucky with which field changed.** A type rename is caught. An action change (`started` → `starred`) is not, and it would break the star counts silently.
- **Warnings reach no one.** Silver's `repo_id` warning went from 77 (after the November backfill) to 81 and then 90 during this drill. A `severity: warn` test exits 0, so it never alerts.
- **The retry delays the alert for a failing test.** `dbt_build` retries once to survive a dropped warehouse connection. A failing test fails again 5 minutes later with the same result.
- **Detection waits for the daily run.** A rename early in a day is found the next day at 00:00 UTC at the earliest.

## Action items

| action | type | status |
|---|---|---|
| DAG params `dbt_target` / `silver_schema`, so a drill can run end to end against a copy of silver and dev | mitigate | Done (this PR) |
| Test the action of WatchEvents: `accepted_values` on `stg_events.action` with `where: "event_type = 'WatchEvent'"` and values `['started']`, severity `error`, since a different action means wrong star counts | detect | TODO |
| Send dbt warnings somewhere people look (e.g. a daily Slack summary of warned tests with their counts) | detect | TODO (already in the README) |
| Detection bounded by the daily schedule (up to about a day) | detect | Accepted for v0.1: daily data, one consumer, and a skipped day recovers by itself (see Response) |
| Keep `dbt_build`'s retry although a failing test waits 5 more minutes | mitigate | Accepted: a dropped connection is more likely than an upstream rename, and the retry costs nothing else |
| Point the comment on the DAG params at this file instead of `docs/postmortems/` | other | Done (this PR) |

## Predictions

Written before the trigger, then checked against the run.

| # | prediction | result |
|---|---|---|
| 1 | Only the source `accepted_values` on `event_type` fails, with 1 result (`('StarEvent', 5479)`): the test groups by value | ✅ `Got 1 result` |
| 2 | `assert_bronze_matches_silver` passes: it compares ids, and the rename changed none | ✅ |
| 3 | `PASS=9 WARN=1 ERROR=1 SKIP=21 TOTAL=32`: everything downstream of the silver source is skipped, `snap_repo` included | ✅ exact |
| 4 | `dbt source freshness` passes: the copy keeps this morning's `_silver_loaded_at` | ✅ |
| 5 | One Slack alert, 9–10 minutes after the trigger (attempt, 5-minute retry delay, attempt) | ⚠️ one alert as predicted, but after ~8 minutes: `download_upload` and `bronze_silver` took ~2.5 minutes, since every file was already uploaded and bronze had no new files |
| 6 | Dev's `fct_events` and `dim_repo` get no new version | ✅ still v28 and v15 |
| 7 | If the action changed instead (`started` → `starred`), no test fails | not run; follows from the code (see Root cause) |

## How to rerun this drill

Run on a day without a scheduled run in progress. The DAG must be unpaused, since a paused DAG doesn't run manual runs. If it was paused, let catchup finish first, so the copy matches bronze.

```sql
-- 1. Copy silver
CREATE SCHEMA IF NOT EXISTS workspace.silver_drill;
CREATE OR REPLACE TABLE workspace.silver_drill.events DEEP CLONE workspace.silver.events;

-- 2. Break the copy (check the table name first)
UPDATE workspace.silver_drill.events
SET event_type = 'StarEvent'
WHERE event_type = 'WatchEvent' AND event_date = '2026-11-20';
```

3. In the Airflow UI, trigger `gh_lakehouse` with `dbt_target = dev` and `silver_schema = silver_drill`. Check the first lines of `dbt_build`'s log for `--target dev --vars '{silver_schema: silver_drill}'`.
4. Expected: `dbt_build` fails twice with `PASS=9 WARN=1 ERROR=1 SKIP=21` (counts as of 2026-12-01), `dbt_source_freshness` passes, one Slack alert.
5. Check that prod is unchanged (`docs/queries/layer_counts.sql`) and that dev's gold tables have no new version (`DESCRIBE HISTORY ... LIMIT 1`).
6. Clean up: `DROP SCHEMA workspace.silver_drill CASCADE;` and add a note on the failed run in the Airflow UI saying it was a drill.
