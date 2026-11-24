{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['repo_id', 'event_date'],
    on_schema_change='fail',
    liquid_clustered_by=['event_date']
) }}

with relevant as (
    -- only the events this table counts
    select repo_id, event_date, event_type, _silver_loaded_at
    from {{ ref('fct_events') }}
    where event_type = 'ForkEvent'
       or (event_type = 'WatchEvent' and action = 'started')
)

select
    repo_id,
    event_date,
    count_if(event_type = 'WatchEvent')  as stars,
    count_if(event_type = 'ForkEvent')   as forks,
    max(_silver_loaded_at)               as _max_silver_loaded_at
from relevant

{% if is_incremental() %}
-- recompute every day that got new stars or forks, as a whole day
where event_date in (
    select event_date
    from relevant
    where _silver_loaded_at > (
        select coalesce(max(_max_silver_loaded_at), timestamp'1900-01-01') from {{ this }}
    )
)
{% endif %}

group by repo_id, event_date
