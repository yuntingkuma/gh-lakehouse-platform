-- One row per repo: its latest name and when that name first appeared.
-- Feeds snap_repo, the snapshot experiment for ADR 0003.
with named as (
    select repo_id, repo_name, created_at, event_id
    from {{ ref('fct_events') }}
    where repo_id <> -1
),

latest as (
    select repo_id, repo_name
    from named
    qualify row_number() over (
        partition by repo_id order by created_at desc, event_id desc
    ) = 1
)

select
    l.repo_id,
    l.repo_name,
    min(n.created_at)  as name_first_seen_at
from latest as l
join named as n
    on n.repo_id = l.repo_id and n.repo_name = l.repo_name
group by l.repo_id, l.repo_name
