select
    event_id,
    event_type,
    created_at,
    event_date,
    actor_id,
    actor_login,
    repo_id,
    repo_name,
    org_login,
    payload:action::string               as action,
    payload:ref::string                  as ref,
    payload:ref_type::string             as ref_type,
    case
        when event_type = 'PushEvent' and payload:ref::string like 'refs/heads/%'
            then regexp_replace(payload:ref::string, '^refs/heads/', '')
        when event_type in ('CreateEvent', 'DeleteEvent') and payload:ref_type::string = 'branch'
            then payload:ref::string
    end                                  as branch,
    payload:pull_request.number::bigint  as pr_number,
    payload,
    _silver_loaded_at
from {{ source('silver', 'events') }}
