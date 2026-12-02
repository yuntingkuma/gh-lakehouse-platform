-- Current name per repo, for snap_repo (ADR 0003). From dim_repo's current period,
-- not min(created_at) of the name, which would miss a rename back (A -> B -> A).
select
    repo_id,
    repo_name,
    valid_from  as name_first_seen_at
from {{ ref('dim_repo') }}
where valid_to = timestamp'9999-12-31'
    and repo_id <> -1
