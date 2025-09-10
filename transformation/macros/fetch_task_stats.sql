
{% macro fetch_task_stats() %}
    {{ print("failure on run end") }}
    insert into {{ source('helix_poc_audit_proj', 'ERROR_STATS') }}
    SELECT 
        123 as execution_run_id, 
        123 as error_id,
        123 as job_id,
        123 as task_id,
        123 as batch_id,
        null as ERROR_MSG,
        null as ERROR_TYPE

{% endmacro %}