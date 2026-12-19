{{ config(materialized='table') }}

with named as (
    select actor_id, actor_login, created_at, event_id
    from {{ ref('fct_events') }}
),

flagged as (
    -- 1 where the login differs from the actor's previous event: a new period starts
    select
        *,
        case
            when actor_login <=> lag(actor_login) over (
                partition by actor_id order by created_at, event_id
            ) then 0
            else 1
        end as is_new_period
    from named
),

numbered as (
    -- running total of period starts = a period number within each actor
    select
        *,
        sum(is_new_period) over (
            partition by actor_id order by created_at, event_id
            rows between unbounded preceding and current row
        ) as period
    from flagged
),

periods as (
    select actor_id, actor_login, min(created_at) as valid_from
    from numbered
    group by actor_id, actor_login, period
)

select
    actor_id,
    actor_login,
    valid_from,
    coalesce(
        lead(valid_from) over (partition by actor_id order by valid_from),
        timestamp'9999-12-31'
    ) as valid_to
from periods
-- test，
