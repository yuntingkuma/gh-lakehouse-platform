{% test always_null(model, column_name) %}
-- Fails for every row where the column has a value. On bronze's _rescued_data, a
-- value means Auto Loader found data that didn't fit the schema: the upstream
-- format changed (ADR 0001).
select {{ column_name }}
from {{ model }}
where {{ column_name }} is not null
{% endtest %}
