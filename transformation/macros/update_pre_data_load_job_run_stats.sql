
{% macro update_pre_data_load_job_run_stats(batch_name,job_name) %}
--batch_name as arg

        {{ log("Auditing Entries for JOB_RUN_STATS before job run..... ", info=True) }}       

        {% set query %}
        INSERT INTO {{ source('helix_analytics_de_proj_audit', 'JOB_RUN_STATS') }}
        --DA_HELIX_DB_TEST.HELIX_AUDIT.JOB_RUN_STATS

        with batch_dtls_cte AS (
            SELECT distinct batch_id as batch_id from 
            {{ source('helix_analytics_de_proj_audit', 'BATCH_METADATA') }}
            --DA_HELIX_DB_TEST.HELIX_AUDIT.BATCH_METADATA
                where batch_name = '{{ batch_name }}'
        ),
        job_dtls_cte AS (
            SELECT distinct job_id, job_name as job_name from 
            {{ source('helix_analytics_de_proj_audit', 'JOB_METADATA') }} job_meta_tbl, batch_dtls_cte cte
            --DA_HELIX_DB_TEST.HELIX_AUDIT.JOB_METADATA
                where job_meta_tbl.batch_id = cte.batch_id
                and lower(job_name) = '{{ job_name }}'
        ),
        batch_run_dtls_cte AS (
            SELECT distinct execution_run_id as execution_run_id from 
            {{ source('helix_analytics_de_proj_audit', 'BATCH_RUN_STATS') }} batch_stats_tbl, batch_dtls_cte cte
            --DA_HELIX_DB_TEST.HELIX_AUDIT.BATCH_RUN_STATS
            where batch_stats_tbl.batch_id = cte.batch_id 
            and status='RUNNING' -- and running state
    )
    ,       --get previous batch execution status
        previous_exec_batch_sts_cte AS (
            -- During very first run this CTE will produce no results. In final select statement results will be empty. 
            --Select from multiple CTE will yield no results, if one of CTE is empty
            --To force result, applying max function which will return null here. 
            -- in select from multiple CTE will work, even if one of CTE has null value 
            select max(status) as status,max(EXECUTION_RUN_ID) as EXECUTION_RUN_ID from (
            select status,EXECUTION_RUN_ID,ROW_NUMBER() OVER (ORDER BY BATCH_START_TIME DESC) as rn from 
            {{ source('helix_analytics_de_proj_audit', 'BATCH_RUN_STATS') }}
            where batch_id in (select batch_id from batch_dtls_cte)
            --select second highest entry as batch is already inserted as this point for current execution
            )A where A.rn=2
        ),
        --get previous job execution status
        previous_exec_job_sts_cte AS (
            select coalesce(
                (
                select distinct status from 
                {{ source('helix_analytics_de_proj_audit', 'JOB_RUN_STATS') }}
                where job_id in (select job_id from job_dtls_cte) and EXECUTION_RUN_ID in (select EXECUTION_RUN_ID from previous_exec_batch_sts_cte)
                --If previous job was not executed becuase of pipeline failure, we have to run in current execution. 
                --So setting status to NOT RUN, if current status returned empty. 
                 ),'NOT RUN') as status
        ),
        --get type of execution(start from failure or start from beginning) from batch table
        batch_type_cte AS (
            --select 'RUN_FRM_BEGIN' as batch_type
            SELECT distinct batch_type as batch_type from 
            {{ source('helix_analytics_de_proj_audit', 'BATCH_METADATA') }}
            where batch_name = '{{ batch_name }}'
        )

        SELECT 
        t2.execution_run_id AS  execution_run_id, 
        current_session() as job_run_id,
        t1.job_id as job_id,
        t1.job_name as job_name,
        current_timestamp as job_start_time,
        null,
      --  'RUNNING' as status,
             CASE 
        WHEN COALESCE(batch_type_cte.batch_type, '')='RUN_FRM_BEGIN' THEN 'RUNNING'
        ELSE
            CASE 
            --batch will have only two status,SUCCESS OR FAILED. IF failed go inside case stament to see the status of job
            WHEN previous_exec_batch_sts_cte.status = 'FAILED' THEN
            --job can have status as SUCCESS, FAILED or SKIPPED. Only in case of FAILED rerun. If it was SUCCESS, Skip for current run. 
            --If it was skipped, skip again for rerun
                CASE
                WHEN previous_exec_job_sts_cte.status = 'FAILED' THEN 'RUNNING'
                WHEN previous_exec_job_sts_cte.status = 'COMPLETED' THEN 'SKIPPED'
                --If previous job was not executed becuase of pipeline failure, we have to run in current execution
                WHEN previous_exec_job_sts_cte.status = 'NOT RUN' THEN 'RUNNING'
                ELSE previous_exec_job_sts_cte.status
                END 
            --If previous batch excution was success , current run is basically RUNNING
            ELSE 'RUNNING'
            END 
        END AS status,

        CURRENT_USER() as CREATED_BY,
        CURRENT_DATE() as CREATED_DATE,  
        CURRENT_USER() as MODIFIED_BY,
        CURRENT_DATE() as MODIFIED_DATE 
       from job_dtls_cte t1, batch_run_dtls_cte t2 , previous_exec_job_sts_cte, previous_exec_batch_sts_cte, batch_type_cte
    {% endset %}

     --calling the macro query to insert the status of a job
     {% do run_query(query) %}
{% endmacro %}
