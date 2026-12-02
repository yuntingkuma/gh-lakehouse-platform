# Postmortem: upstream event type rename (drill)

Date: 2026-12-01
Type: Drill. Nothing real was affected.

## Summary

I simulated GitHub renaming `WatchEvent` to `StarEvent`: in a copy of silver, the 5,479 WatchEvents of 2026-11-20 got the new type. Then I triggered the DAG by hand against that copy, with dbt writing to dev.

The source `accepted_values` test on `event_type` failed, everything downstream of silver was skipped, and one Slack alert came about 8 minutes after the trigger. Freshness and the bronze vs silver reconciliation both passed, since neither looks at the values.

I wrote down seven predictions before the run (below). The checkable ones held, except the alert came about two minutes sooner than I guessed. The one I couldn't run found a gap: if the WatchEvent *action* changed instead of the type, nothing would fail.

## Impact

None. The broken data was in `workspace.silver_drill.events` (a `DEEP CLONE`), and dbt ran with `--target dev`. Afterwards prod silver and `gold.fct_events` still had 5,773,449 rows and no `StarEvent`, and dev's `fct_events` and `dim_repo` had no new table version.

If it had been real, every daily run would skip all of gold and `snap_repo` until someone fixed it. Gold would stop at the last good day, with no wrong numbers but no new ones. Bronze and silver would keep loading.

## Timeline (UTC)

| time | event |
|---|---|
| 06:47:48 | silver cloned to `silver_drill.events` |
| 06:56:39 | `UPDATE ... SET event_type = 'StarEvent' WHERE event_type = 'WatchEvent' AND event_date = '2026-11-20'` (5,479 rows) |
| 06:57:36 | manual run triggered, `dbt_target = dev`, `silver_schema = silver_drill` |
| 06:58:59 | `download_upload` done (all files already there) |
| 07:00:04 | `bronze_silver` done (no new files) |
| 07:00:14 | `dbt_source_freshness` passed |
| 07:00:27 | `dbt_build` failed: `PASS=9 WARN=1 ERROR=1 SKIP=21` |
| 07:05:43 | retry failed the same way |
| 07:05 | Slack alert |

## Detection

The failing test reported one row, `('StarEvent', 5479)`, because `accepted_values` groups by value. That was enough to see the cause from the log.

What didn't catch it: freshness only checks when silver was last loaded; `assert_bronze_matches_silver` compares ids, and the rename changed none; the gold contracts never ran because their models were skipped.

The 8 minutes only apply to the drill. In production the DAG runs at 00:00 UTC, so a real rename would be found by the next daily run, up to a day after it starts.

## Root cause

The trigger was simulated: an upstream we don't control renamed a type. Two things make that matter. Silver keeps whatever GH Archive sends, on purpose. And gold depends on exact strings: `fct_repo_daily_activity` counts stars as `event_type = 'WatchEvent' AND action = 'started'`.

The type is covered by `accepted_values`. The action isn't covered by anything. If WatchEvents arrived with `action = 'starred'`, the model would filter them out before counting, so repos with only stars would get no row at all (the `stars + forks > 0` check wouldn't fire either). Every test would pass and stars would drop to zero. I worked this out from the code; I didn't run it.

## If it were real

1. Check it's GitHub's change, not ours: their changelog, and the raw file for the first affected hour.
2. Map the new name to the old meaning in `stg_events`, add it to the accepted list, and add a unit test. Adding it to the accepted list alone would make the run green with zero stars.
3. No backfill needed. `fct_events` picks up every silver row newer than what it last merged, and the failed runs merged nothing, so the first good run catches up and `fct_repo_daily_activity` recomputes those days.

## What went well, what didn't

Went well:

- It stopped at the source test, before any model ran.
- The DAG params let the whole pipeline run against a copy without touching prod; scheduled runs still use `prod` and `silver`.
- Rerunning `download_upload` and `bronze_silver` on the real volumes changed nothing.
- One alert, as expected.

Didn't:

- The action gap above. Which field changed decided whether we'd notice.
- Warnings still reach nobody. Silver's `repo_id` warning was at 90 during the drill (77 after the November backfill).
- `dbt_build`'s retry adds 5 minutes before the alert when a test fails. It's there for dropped connections.

## Action items

| action | status |
|---|---|
| `dbt_target` / `silver_schema` params on the DAG, so drills can run end to end on a copy | done |
| Test WatchEvent actions: `accepted_values` on `stg_events.action`, `where: "event_type = 'WatchEvent'"`, values `['started']`, severity error | todo |
| Send dbt warnings somewhere people look | todo |
| Detection limited by the daily schedule | accepted for v0.1: daily data, one user, and missed days recover by themselves |
| Keep the `dbt_build` retry | accepted: a dropped connection is more likely than an upstream rename |

## Predictions

Written before the trigger.

| # | prediction | result |
|---|---|---|
| 1 | Only the source `accepted_values` on `event_type` fails, with 1 result | ✅ |
| 2 | `assert_bronze_matches_silver` passes (ids unchanged) | ✅ |
| 3 | `PASS=9 WARN=1 ERROR=1 SKIP=21`, `snap_repo` skipped too | ✅ exact |
| 4 | Freshness passes (the copy keeps `_silver_loaded_at`) | ✅ |
| 5 | One Slack alert, 9–10 minutes after the trigger | ⚠️ one alert, but at ~8 minutes: the first two tasks took ~2.5 minutes since there was nothing to load |
| 6 | Dev's `fct_events` and `dim_repo` get no new version | ✅ |
| 7 | An action change (`started` → `starred`) would fail no test | not run, from the code |

## Rerunning the drill

The DAG has to be unpaused (manual runs on a paused DAG don't start). If it was paused, let catchup finish before cloning, so the copy matches bronze.

```sql
CREATE SCHEMA IF NOT EXISTS workspace.silver_drill;
CREATE OR REPLACE TABLE workspace.silver_drill.events DEEP CLONE workspace.silver.events;

UPDATE workspace.silver_drill.events
SET event_type = 'StarEvent'
WHERE event_type = 'WatchEvent' AND event_date = '2026-11-20';
```

Trigger `gh_lakehouse` with `dbt_target = dev` and `silver_schema = silver_drill`, and check that `dbt_build`'s log shows `--target dev --vars '{silver_schema: silver_drill}'`. Expect two failed `dbt_build` attempts, a passing freshness check and one alert. Afterwards compare `docs/queries/layer_counts.sql` with before, check `DESCRIBE HISTORY` on dev's gold tables, then `DROP SCHEMA workspace.silver_drill CASCADE` and add a note on the run in the Airflow UI.
