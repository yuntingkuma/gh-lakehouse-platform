{{ config(materialized='table') }}

with named as (
    select repo_id, repo_name, created_at, event_id
    from {{ ref('fct_events') }}
    where repo_id <> -1
),

flagged as (
    -- 1 where the name differs from the repo's previous event: a new period starts
    select
        *,
        case
            when repo_name <=> lag(repo_name) over (
                partition by repo_id order by created_at, event_id
            ) then 0
            else 1
        end as is_new_period
    from named
),

numbered as (
    -- running total of period starts = a period number within each repo
    select
        *,
        sum(is_new_period) over (
            partition by repo_id order by created_at, event_id
            rows between unbounded preceding and current row
        ) as period
    from flagged
),

periods as (
    select repo_id, repo_name, min(created_at) as valid_from
    from numbered
    group by repo_id, repo_name, period
)

select
    repo_id,
    repo_name,
    valid_from,
    coalesce(
        lead(valid_from) over (partition by repo_id order by valid_from),
        timestamp'9999-12-31'
    ) as valid_to
from periods

union all

-- Kimball's unknown member, for the -1 key in the facts
select -1, 'Unknown', timestamp'1900-01-01', timestamp'9999-12-31'
