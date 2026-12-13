{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['event_id', 'event_date'],
    skip_matched_step=true,
    on_schema_change='fail',
    liquid_clustered_by=['event_date']
) }}

select
    event_id,
    event_type,
    created_at,
    event_date,
    actor_id,
    actor_login,
    coalesce(repo_id, -1)  as repo_id,
    repo_name,
    org_login,
    action,
    branch,
    pr_number,
    _silver_loaded_at
from {{ ref('stg_events') }}

{% if is_incremental() %}
where _silver_loaded_at > (
    select coalesce(max(_silver_loaded_at), timestamp'1900-01-01') from {{ this }}
)
{% endif %}
