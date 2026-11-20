-- One row per repo: its current name and when that name's period started.
-- Feeds snap_repo, the snapshot experiment for ADR 0003.
-- Taken from dim_repo's current period, not min(created_at) of the latest name:
-- for A -> B -> A that min is the first A period, older than B's start, so the
-- snapshot's updated_at would go backwards and the change back to A would never
-- be recorded.
select
    repo_id,
    repo_name,
    valid_from  as name_first_seen_at
from {{ ref('dim_repo') }}
where valid_to = timestamp'9999-12-31'
    and repo_id <> -1
