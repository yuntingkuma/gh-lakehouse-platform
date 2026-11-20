# 3. Repo and actor history (SCD Type 2): computed from events, not snapshots

Status: Accepted
Date: 2026-11-21

## Context

Repositories and accounts get renamed. GH Archive events carry the name at the time of the event (`repo.name`, `actor.login`), keyed by ids that don't change (`repo.id`, `actor.id`). In the 14 hours loaded so far (693,212 events), 422 of 337,347 repo ids appear with more than one name (419 changed once, 3 changed twice, all to a new name each time) and 50 of 233,142 actor ids with more than one login. For example, repo `1311457756` is `devexhq/worktree-cli` on 2026-10-02 05:19:12 and `devexhq/dovo` from 2026-10-20 01:49:12.

The gold layer needs dimensions that answer "what was this repo called when the event happened", so it keeps a row per name with a validity range (SCD Type 2). Two facts reference these ids: `fct_events` and `fct_repo_daily_activity`, both with `repo_id = -1` for events that have no repo.

The source is append-only: silver only ever inserts events, never updates them, and every past event keeps the name it had. The roadmap planned dbt snapshots for SCD Type 2. A dbt snapshot compares a source table with what it stored on its previous run; with the timestamp strategy, a row is a new version when its `updated_at` is newer, and `dbt_valid_from` is that `updated_at` value. With the check strategy, `dbt_valid_from` is the time the snapshot runs. Snapshots ignore `--full-refresh`: their history can't be rebuilt.

Both approaches were built and compared on the same data in the dev schema.

## Options

**A. dbt snapshot of a "current state" model**

- `int_repo_current`: one row per repo with its current name and `name_first_seen_at`, the start of that name's period, taken from `dim_repo`'s current period (option B). `snap_repo` snapshots it with `strategy: timestamp`, `unique_key: repo_id`, `updated_at: name_first_seen_at`.
- `updated_at` has to move forward exactly when the name changes. "Last seen" would record a new version every time a repo has a new event, even with no rename. The first version used `min(created_at)` of the latest name, which goes backwards for A → B → A: after a change back to A, the min is the first A period, older than B's start, so the timestamp strategy would never record the change. Reading the current period from `dim_repo` fixes this; the first version and the fixed one give identical rows on the current data (no repo changes back), and a second snapshot run recorded 0 changes.
- Tested: the first run stored 337,347 rows, one per repo, all current. The 422 renamed repos got one row each. Repo `1311457756` has a single row, `devexhq/dovo`, with `dbt_valid_from` = `2026-10-20 01:49:12`; `devexhq/worktree-cli` is in the events but never reached the snapshot. On its first run every repo is new to the snapshot, so it can only record each repo's current name.
- History would build up from the first run onward, one state per run: two renames between runs record only the second.
- Pros: the standard dbt tool for SCD Type 2; works for any source, including tables that overwrite rows.
- Cons: misses all history before its first run, even though it's in the events; can't be rebuilt after a mistake, a schema move or late data; needs an extra model and a scheduled run; the timestamp strategy is only correct if `updated_at` is designed carefully (see above), and getting it right here needed option B's logic anyway.

**B. Compute the periods from the events (gaps and islands)**

- Per repo, ordered by `created_at, event_id`: mark each event whose name differs from the previous event's (`<=>` with `lag`), number the periods with a running sum of those marks, group by `(repo_id, repo_name, period)` to get each period's first event as `valid_from`, and take the next period's `valid_from` as `valid_to` (`9999-12-31` for the current name). A table, rebuilt on every run.
- Tested on `dim_repo`: 337,773 rows = 337,772 name periods counted independently from `fct_events` + the unknown member. 0 gaps or overlaps between a repo's periods. Every one of the 693,212 events joins exactly one row on `repo_id` and `valid_from <= created_at < valid_to`, and the name on that row is the event's own `repo_name`. Repo `1311457756` has two rows: `devexhq/worktree-cli` from 2026-10-02 05:19:12 to 2026-10-20 01:49:12, then `devexhq/dovo`.
- A unit test with fake events named A, B, A checks that a name changing back gives three periods; grouping by name alone would merge the two A periods.
- `dim_actor` uses the same logic: 233,192 rows (50 actors with two periods), and every event joins exactly one row with its own login.
- Pros: full history from the first event loaded; rebuildable at any time, so late data, fixes and schema moves just need a rebuild.
- Cons: a full pass over `fct_events` on every run; only works because the source keeps every past state.

**C. SCD Type 1: one row per id with the latest name**

- This is what the snapshot holds after one run. Simplest, but an event from 2026-10-02 would be shown under a name the repo only got on 2026-10-20.

**D. No dimension: use the name stored on each fact row**

- `fct_events` already has `repo_name` at event time, which answers "what was it called then" for that event. But there is no place to ask for a repo's current name or to list its names, no row for the unknown member `-1`, and no home for repo attributes added later.

## Decision

We will build `dim_repo` and `dim_actor` from the events (option B), as tables rebuilt on every run, with `valid_from` / `valid_to` and `9999-12-31` for the current period. `dim_repo` includes Kimball's unknown member: `repo_id = -1`, name `Unknown`, valid from `1900-01-01` to `9999-12-31`, so the facts' `-1` key always joins. `dim_actor` has none: `actor_id` is never NULL.

`snap_repo` stays in the project as the tested snapshot example and the evidence for this decision. It reads `dim_repo` through `int_repo_current`; no model depends on it.

## Consequences

- `valid_from` is the first time a name was seen, not when the rename happened. The rename is somewhere between the old name's last event and the new name's first event: for repo `1311457756`, between 2026-10-02 05:19:12 and 2026-10-20 01:49:12, an 18-day window, because only 14 scattered hours are loaded. The window shrinks as more hours are loaded.
- "Current" means the latest name seen in the loaded events, not the name on GitHub today. A repo renamed after its last loaded event keeps its old name as current.
- History starts at the earliest loaded hour. Names a repo had before that are unknown.
- Each run re-reads all of `fct_events` (693,212 rows now; window functions partitioned by id). Fine at this size; when it isn't, only ids with new events need recomputing.
- Late data needs nothing special: the next rebuild puts a backfilled event in the right period.
- Joins from a fact use `repo_id` plus `valid_from <= created_at < valid_to`. Because the current period ends at `9999-12-31` instead of NULL, one condition covers every row, including the unknown member.
- Ties are broken by `event_id`, so a run always gives the same periods. No repo has two names in the same second in the current data.
- If silver ever stops keeping every past event (for example, deduplicating to one row per repo), this decision has to be revisited: option B needs the full event history, and only a snapshot can keep history from a source that overwrites rows.
- `snap_repo` can't be rebuilt. Moving it to the prod `snapshots` schema starts a new history from that first prod run.
