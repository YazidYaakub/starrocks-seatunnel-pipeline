{# A model's +schema names its database as is (gold), not prefixed with the target's (platform_gold). #}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {{ custom_schema_name | trim if custom_schema_name else target.schema }}
{%- endmacro %}
