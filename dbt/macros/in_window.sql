{# The Batch's window, the same one SeaTunnel copied: [window_start, cutoff). #}
{% macro in_window(column='updated_at') -%}
  {%- if is_incremental() -%}
    where {{ column }} >= '{{ var("window_start") }}' and {{ column }} < '{{ var("cutoff") }}'
  {%- endif -%}
{%- endmacro %}
