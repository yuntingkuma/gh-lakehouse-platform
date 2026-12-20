{% macro drop_ci_schema() %}
    {% if target.name != 'ci' or not target.schema.startswith('dbt_ci_') %}
        {{ exceptions.raise_compiler_error("drop_ci_schema only drops dbt_ci_* schemas with --target ci") }}
    {% endif %}
    {% do run_query("drop schema if exists " ~ target.database ~ "." ~ target.schema ~ " cascade") %}
    {{ log("Dropped " ~ target.database ~ "." ~ target.schema, info=True) }}
{% endmacro %}
