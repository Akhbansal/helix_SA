{% macro get_max_modified_timestamp(task_name) %}
    select
        COALESCE(max(TARGET_LAST_LOADED_TIME), to_timestamp_ntz('1900-01-01')) as TARGET_LAST_LOADED_TIME
    from {{ source('helix_analytics_de_proj', 'TASK_METADATA') }}
    where task_name = '{{ task_name }}'
{% endmacro %}