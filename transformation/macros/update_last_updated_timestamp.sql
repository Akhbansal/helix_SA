--updating the target table loaded time in metadata table for last modified timestamp of source table 
{% macro update_last_updated_timestamp(target_table_name,task_name) %}
    update {{ source('helix_analytics_de_proj_audit', 'TASK_METADATA') }}
    set TARGET_LAST_LOADED_TIME = (select max(MODIFIED_TIMESTAMP) from {{ target_table_name }})
    --where SOURCE_TABLE_NAME = '{{ source_table_name }}'
    where task_name = '{{ task_name }}'
{% endmacro %}