
{% macro update_post_data_load_job_run_stats(batch_name,job_name,status) %}

        {{ log("Auditing Entries for JOB_RUN_STATS after job run..... ", info=True) }}       
          {% set query %}
        UPDATE {{ source('helix_analytics_de_proj_audit', 'JOB_RUN_STATS') }} stats_tbl -- table details in sources.yml

        SET 
        JOB_END_TIME  = current_timestamp(),
        --STATUS = '{{status}}',
        --Update status only if current status is running, else take previous status
        STATUS = (CASE WHEN STATUS='RUNNING' THEN '{{status}}' ELSE STATUS END) ,

        MODIFIED_BY = CURRENT_USER(),
        MODIFIED_DATE = CURRENT_DATE()
         FROM (
                with batch_dtls_cte AS (
                    SELECT distinct batch_id as batch_id from 
                    {{ source('helix_analytics_de_proj_audit', 'BATCH_METADATA') }}
                --DA_HELIX_DB_TEST.HELIX_AUDIT.BATCH_METADATA
                    where batch_name = '{{batch_name}}'
                ),
                job_dtls_cte AS (
        SELECT distinct job_id, job_name as job_name from 
        {{ source('helix_analytics_de_proj_audit', 'JOB_METADATA') }} job_meta_tbl, batch_dtls_cte cte
            where job_meta_tbl.batch_id = cte.batch_id
            and lower(job_name) = '{{ job_name }}'
    ),
    batch_run_dtls_cte AS (
        SELECT distinct execution_run_id as execution_run_id from 
       {{ source('helix_analytics_de_proj_audit', 'BATCH_RUN_STATS') }} batch_stats_tbl, batch_dtls_cte cte
            where batch_stats_tbl.batch_id = cte.batch_id 
            and status='RUNNING' -- and running state
    )
         select t1.execution_run_id,t2.job_id from batch_run_dtls_cte t1,job_dtls_cte t2
         ) as t
        
         WHERE stats_tbl.execution_run_id = t.execution_run_id 
         and stats_tbl.job_id = t.job_id
         --At this point task will be either running or skipped
         and status in ('RUNNING','SKIPPED');

         {% endset %}

    {{ log("Running query to update job run stats...", info=True) }}

    {% do run_query(query) %}

    {{ log("Query executed successfully.", info=True) }}
    
{% endmacro %}