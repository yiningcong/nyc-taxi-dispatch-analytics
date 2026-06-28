{% macro apply_standard_filters(alias='') %}
    {%- set prefix = alias ~ '.' if alias else '' -%}
{{ prefix }}{{ var('soft_delete_flag', 'is_deleted') }} = false
{% endmacro %}
