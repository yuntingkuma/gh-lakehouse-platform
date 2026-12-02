-- One silver row per distinct bronze event id. Ids, not counts, so a missing row
-- and an extra one can't cancel out.
with bronze_ids as (
    select distinct id as event_id
    from {{ source('bronze', 'events') }}
),

silver as (
    select event_id
    from {{ source('silver', 'events') }}
)

select 'missing in silver' as problem, b.event_id
from bronze_ids as b
left anti join silver as s on s.event_id = b.event_id

union all

select 'not in bronze' as problem, s.event_id
from silver as s
left anti join bronze_ids as b on b.event_id = s.event_id

union all

select 'duplicate in silver' as problem, event_id
from silver
group by event_id
having count(*) > 1
