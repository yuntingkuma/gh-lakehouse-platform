-- Each actor has exactly one current login period
select actor_id, count(*) as n
from {{ ref('dim_actor') }}
where valid_to = timestamp'9999-12-31'
group by actor_id
having count(*) <> 1
