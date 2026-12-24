{% macro generate_schema_name(custom_schema_name, node) %}{{ custom_schema_name or target.schema }}{% endmacro %}

{# Growth against the same metro N calendar months earlier. Null if that month is missing, so gaps never turn into growth. #}
{% macro growth(now, before) %}100 * ({{ now }} / nullif({{ before }}, 0) - 1){% endmacro %}
