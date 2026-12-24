{% macro window_epoch(ts, seconds=3600) %}
    cast(floor(epoch({{ ts }}) / {{ seconds }}) as bigint) * {{ seconds }}
{% endmacro %}
