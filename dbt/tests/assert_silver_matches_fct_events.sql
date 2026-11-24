-- Every day has as many rows in fct_events as in silver. fct_events (one row per
-- event) is compared, not fct_repo_daily_activity, which only counts stars and forks.
with silver as (
    select event_date, count(*) as n
    from {{ source('silver', 'events') }}
    group by event_date
),

gold as (
    select event_date, count(*) as n
    from {{ ref('fct_events') }}
    group by event_date
)

select
    coalesce(s.event_date, g.event_date)  as event_date,
    s.n                                   as silver_rows,
    g.n                                   as fct_rows
from silver as s
full outer join gold as g
    on s.event_date = g.event_date
where s.n is null
    or g.n is null
    or s.n <> g.n
