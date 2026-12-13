-- One silver row per distinct bronze (event id, date): GH Archive reuses ids on other
-- days (ADR 0005). Keys, not counts, so a missing row and an extra one can't cancel out.
with bronze_keys as (
    select distinct
        id                                  as event_id,
        to_date(substr(created_at, 1, 10))  as event_date
    from {{ source('bronze', 'events') }}
),

silver as (
    select event_id, event_date
    from {{ source('silver', 'events') }}
)

select 'missing in silver' as problem, b.event_id, b.event_date
from bronze_keys as b
left anti join silver as s
    on s.event_id = b.event_id and s.event_date = b.event_date

union all

select 'not in bronze' as problem, s.event_id, s.event_date
from silver as s
left anti join bronze_keys as b
    on b.event_id = s.event_id and b.event_date = s.event_date

union all

select 'duplicate in silver' as problem, event_id, event_date
from silver
group by event_id, event_date
having count(*) > 1
