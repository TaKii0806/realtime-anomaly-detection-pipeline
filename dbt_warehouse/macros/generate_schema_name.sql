{% macro generate_schema_name(custom, node) -%}
    {%- set default_schema = target.schema -%}
    {%- if custom is none -%}
        {{ default_schema }}
    {%- else -%}
        {{ custom | trim }}
    {%- endif -%}
{%- endmacro %}