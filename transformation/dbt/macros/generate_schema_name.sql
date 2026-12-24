{#- Every relation lands in the target schema (DBT_EDP): in Oracle each custom
    schema would be a separate user with its own grants. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ target.schema }}
{%- endmacro %}
