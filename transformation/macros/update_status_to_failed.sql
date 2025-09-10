{% macro update_status_to_failed(task_name,error_msg) %}
    {% set update_task_run_stats_query %}
        UPDATE {{ source('helix_analytics_de_proj_audit', 'TASK_RUN_STATS') }} 
        SET 
         target_count = 0,
        LOAD_END_TIME  = current_timestamp(),
        DURATION_IN_SECONDS = DATEDIFF(SECOND, LOAD_START_TIME::timestamp, LOAD_END_TIME::timestamp),
        STATUS = 'FAILED',
        ERROR_MSG = '{{ error_msg }}' , 
        MODIFIED_BY = CURRENT_USER(),
        MODIFIED_DATE = CURRENT_DATE()
        WHERE STATUS = 'RUNNING' AND TASK_NAME = '{{ task_name }}'
    {% endset %}
    {{ log("Updating task_run_stats status to 'Failed' for task: " ~ task_name, info=True) }}
    {{ run_query(update_task_run_stats_query) }}

   
    {% set update_job_run_stats_query %}

        UPDATE {{ source('helix_analytics_de_proj_audit', 'JOB_RUN_STATS') }} stats_tbl -- table details in sources.ym
        SET 
        JOB_END_TIME  = current_timestamp(),
        STATUS = 'FAILED',
        MODIFIED_BY = CURRENT_USER(),
        MODIFIED_DATE = CURRENT_DATE()

        FROM (
              task_run_dtls AS (
                SELECT distinct execution_run_id as execution_run_id,job_run_id from 
                {{ source('helix_analytics_de_proj_audit', 'TASK_RUN_STATS') }}  
                where AND TASK_NAME = '{{ task_name }}'
                and status='FAILED' -- and running state
    ) select * from task_run_dtls 
         ) as t
         where stats_tbl.job_run_id=t.job_run_id 
         and stats_tbl.execution_run_id=t.execution_run_id
    {% endset %}


    {{ log("Updating job_run_stats status to 'Failed' for task: " ~ task_name, info=True) }}
    {{ run_query(update_job_run_stats_query) }}
{% endmacro %}