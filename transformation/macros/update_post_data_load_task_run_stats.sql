
{% macro update_post_data_load_task_run_stats(target_table_name,batch_name,task_name,status,error_msg,where_clause_source_col_name) %}

        {{ log("Auditing Entries for TASK_RUN_STATS after model run..... ", info=True) }}       
  {% set query %}
        UPDATE {{ source('helix_analytics_de_proj_audit', 'TASK_RUN_STATS') }} stats_tbl-- table details in sources.yml

        SET 
         target_count = 
         CASE WHEN UPPER('{{status}}')='FAILED' THEN 0
         WHEN SOURCE_COUNT = 0 THEN 0
        ELSE t.target_count
        END,
        LOAD_END_TIME  = current_timestamp(),
        DURATION_IN_SECONDS = DATEDIFF(SECOND, LOAD_START_TIME::timestamp, LOAD_END_TIME::timestamp),
        -- STATUS = '{{status}}',
        --Update status only if current status is running, else take previous status
        STATUS = (CASE WHEN STATUS='RUNNING' THEN '{{status}}' ELSE STATUS END) ,

        ERROR_MSG = '{{ error_msg }}' , 
        MODIFIED_BY = CURRENT_USER(),
        MODIFIED_DATE = CURRENT_DATE()
        FROM -- CTE to fetch the row count of target table
        (
            with tgt_count_cte as (
                SELECT count(*) as target_count FROM {{ target_table_name }} 
                where to_timestamp(modified_timestamp) = (select max(TARGET_LAST_LOADED_TIME) from 
                {{ source('helix_analytics_de_proj_audit', 'TASK_METADATA') }}
            --where SOURCE_TABLE_NAME = '{{ source_table_name }}'
            where task_name = '{{ task_name }}')
                --overall count of table is been populated
            ),
             task_dtls_cte as (
            SELECT distinct task_id as task_id,job_id from {{ source('helix_analytics_de_proj_audit','TASK_METADATA') }}
            where task_name = '{{ task_name }}'
        ),
        batch_dtls_cte AS (
        SELECT distinct batch_id as batch_id from 
        {{ source('helix_analytics_de_proj_audit', 'BATCH_METADATA') }}
        --DA_HELIX_DB_TEST.HELIX_AUDIT.BATCH_METADATA
            where batch_name = '{{ batch_name }}'
            ),
        batch_run_dtls_cte AS (
            SELECT distinct execution_run_id as execution_run_id from 
        {{ source('helix_analytics_de_proj_audit', 'BATCH_RUN_STATS') }} batch_stats_tbl, batch_dtls_cte cte
            
            where batch_stats_tbl.batch_id = cte.batch_id 
            --and status='RUNNING' -- and running state
    )
            select * from tgt_count_cte,batch_run_dtls_cte,batch_dtls_cte,task_dtls_cte
         ) as t
         
         WHERE stats_tbl.task_id= t.task_id and stats_tbl.EXECUTION_RUN_ID= t.execution_run_id
         --At this point task will be either running or skipped
         and status in ('RUNNING', 'SKIPPED') --

        {% endset %}

    {{ log("Running query to update task run stats...", info=True) }}

    {% do run_query(query) %}

    {{ log("Query executed successfully.", info=True) }}
    
{% endmacro %}