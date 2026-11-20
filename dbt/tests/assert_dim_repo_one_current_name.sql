-- Each repo has exactly one current name period
select repo_id, count(*) as n
from {{ ref('dim_repo') }}
where valid_to = timestamp'9999-12-31'
group by repo_id
having count(*) <> 1
