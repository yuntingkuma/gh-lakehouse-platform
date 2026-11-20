-- One row per repo per day: any row returned here is a duplicate grain
select repo_id, event_date, count(*) as n
from {{ ref('fct_repo_daily_activity') }}
group by repo_id, event_date
having count(*) > 1
