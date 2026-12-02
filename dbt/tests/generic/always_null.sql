{% test always_null(model, column_name) %}
-- Fails for every row where the column has a value (e.g. bronze's _rescued_data).
select {{ column_name }}
from {{ model }}
where {{ column_name }} is not null
{% endtest %}
