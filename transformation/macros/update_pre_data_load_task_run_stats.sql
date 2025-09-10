{% macro update_pre_data_load_task_run_stats(source_table_name,target_table_name,batch_name,task_name,where_clause_source_col_name,src_inc_col_name= None) %}

        {{ log("Auditing Entries for TASK_RUN_STATS before model run..... ", info=True) }}       

        {% set src_inc_col_name = src_inc_col_name | default(where_clause_source_col_name, true) %}
        --setting the source row count
        {% set source_count_w_filter = 0 %}
        {% if source_table_name is sequence %} 
                
                {% for table in source_table_name%}
                    {% set count_query %}
                        SELECT count(*) as row_count FROM  {{ table }}

                        {% if where_clause_source_col_name %}
                        where {{ src_inc_col_name }} > 
                        (select COALESCE(max({{ where_clause_source_col_name }}), '1900-01-01') from {{this}})
                        {% endif %}
                    {% endset %}
                    {% if execute %}
                        {% set row_count_result = run_query(count_query) %}
                        {% if row_count_result|length > 0 %}
                            {% set row_count = row_count_result.columns[0].values()[0] %}
                            
                            {{ log("setting up row count for a list of tables........ ", info=True) }}
                            {% set source_count_w_filter = source_count_w_filter + row_count %}
                        {% endif %}
                    {% endif %}
                {% endfor %}
            {% else %}
                
                {% set count_query %}
                    SELECT count(*) as row_count FROM  {{ source_table_name }}

                        {% if where_clause_source_col_name %}
                        where {{ src_inc_col_name }} > 
                        (select COALESCE(max({{ where_clause_source_col_name }}), '1900-01-01') from {{this}})
                        {% endif %}
                {% endset %}
                {% if execute %}
                        {% set row_count_result = run_query(count_query) %}
                        {% set row_count = row_count_result.columns[0].values()[0] %}
                        {{ log("setting up row count for a single source of table........ ", info=True) }}
                        {% set source_count_w_filter =  row_count %}

                {% endif %}
            {% endif %}


        INSERT INTO {{ source('helix_analytics_de_proj_audit', 'TASK_RUN_STATS') }} -- table details in sources.yml

         with batch_dtls_cte AS (
        SELECT distinct batch_id as batch_id from 
        {{ source('helix_analytics_de_proj_audit', 'BATCH_METADATA') }}
        --DA_HELIX_DB_TEST.HELIX_AUDIT.BATCH_METADATA
            where batch_name = '{{ batch_name }}'
    ),
    batch_run_dtls_cte AS (
        SELECT distinct execution_run_id as execution_run_id from 
       {{ source('helix_analytics_de_proj_audit', 'BATCH_RUN_STATS') }} batch_stats_tbl, batch_dtls_cte cte
        --DA_HELIX_DB_TEST.HELIX_AUDIT.BATCH_RUN_STATS
            where batch_stats_tbl.batch_id = cte.batch_id 
            and status='RUNNING' -- and running state
    ),
        -- CTE to fetch the row count of source table
         
        --src_count_cte as (
        --    SELECT count(*) as source_count FROM  {{ source_table_name }}
           
        --),
        -- CTE to fetch the task details from TASK_METADATA table
        task_dtls_cte as (
            SELECT distinct task_id as task_id,job_id,type_of_load from {{ source('helix_analytics_de_proj_audit','TASK_METADATA') }}
            where task_name = '{{ task_name }}'
        )
        ,   --get previous batch execution status
         previous_exec_batch_sts_cte AS (
            -- During very first run this CTE will produce no results. In final select statement results will be empty. 
            --Select from multiple CTE will yield no results, if one of CTE is empty
            --To force result, applying max function which will return null here. 
            -- in select from multiple CTE will work, even if one of CTE has null value 
            select max(status) as status,max(EXECUTION_RUN_ID) as EXECUTION_RUN_ID from (
            select status,EXECUTION_RUN_ID,ROW_NUMBER() OVER (ORDER BY BATCH_START_TIME DESC) as rn from 
            --DA_HELIX_DB_TEST.HELIX_AUDIT.BATCH_RUN_STATS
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
                where job_id in (select job_id from task_dtls_cte) and EXECUTION_RUN_ID in (select EXECUTION_RUN_ID from previous_exec_batch_sts_cte)
                --If previous job was not executed becuase of pipeline failure, we have to run in current execution. 
                --So setting status to NOT RUN, if current status returned empty.            
                ),'NOT RUN') as status
        ),

        --get previous task execution status
        previous_exec_task_sts_cte AS (
            select coalesce(
            (
            select distinct status from 
            --DA_HELIX_DB_TEST.HELIX_AUDIT.TASK_RUN_STATS
            {{ source('helix_analytics_de_proj_audit', 'TASK_RUN_STATS') }}
            where task_id in (select task_id from task_dtls_cte) and EXECUTION_RUN_ID in (select EXECUTION_RUN_ID from previous_exec_batch_sts_cte)
            --If previous task was not executed becuase of pipeline failure, we have to run in current execution. 
                --So setting status to NOT RUN, if current status returned empty. 
            ),'NOT RUN') as status
        ),
        --get type of execution(start from failure or start from beginning) from batch table
        batch_type_cte AS (
            --select 'RUN_FRM_BEGIN' as batch_type   --
            SELECT distinct batch_type as batch_type from 
            {{ source('helix_analytics_de_proj_audit', 'BATCH_METADATA') }}
            where batch_name = '{{ batch_name }}'
        ),

        job_stats_dtls_cte as (
            SELECT distinct job_run_id as job_run_id from 
            {{ source('helix_analytics_de_proj_audit','JOB_RUN_STATS') }}
            job_stats_tbl, batch_run_dtls_cte cte, task_dtls_cte task_cte
            --DA_HELIX_DB_TEST.HELIX_AUDIT.BATCH_RUN_STATS
            where job_stats_tbl.execution_run_id = cte.execution_run_id 
            --Job can be skipped or running at this point
            and status in ('RUNNING' ,'SKIPPED')
            and job_stats_tbl.job_id = task_cte.job_id
        )

        SELECT 
        t3.execution_run_id as execution_run_id, -- run time arg fetched from matillion job
        t4.job_run_id as job_run_id,
        t2.task_id as task_id,
        '{{ task_name}}' as task_name,
        current_timestamp as load_start_time,
        --case when lower(t2.type_of_load)='full-refresh' then t1.source_count 
        --else 
        {{ source_count_w_filter }} as source_count,
        0 as target_count,
        null,
        null,
     --   'RUNNING' as status,
            CASE 
        WHEN COALESCE(batch_type_cte.batch_type,'')='RUN_FRM_BEGIN' THEN 'RUNNING'   --
        ELSE
            CASE 
            --batch will have only two status,SUCCESS OR FAILED. IF failed go inside case stament to see the status of job
            WHEN previous_exec_batch_sts_cte.status = 'FAILED' THEN
            --job can hhave status as SCUCCESS, FAILED or SKIPPED. Only in case of FAILED rerun. If it was SUCCESS, Skip for current run. 
            --If it was skipped, skip again for rerun
                CASE
                WHEN previous_exec_job_sts_cte.status = 'FAILED' THEN 
                    --task can have status as SUCCESS, FAILED or SKIPPED. Only in case of FAILED, rerun. If it was SUCCESS, Skip for current run. 
                    --If it was skipped, skip again for rerun
                    CASE 
                    WHEN previous_exec_task_sts_cte.STATUS = 'FAILED' THEN 'RUNNING'
                    WHEN previous_exec_task_sts_cte.status = 'COMPLETED' THEN 'SKIPPED'
                    --If previous task was not executed becuase of pipeline failure, we have to run in current execution
                    WHEN previous_exec_task_sts_cte.status = 'NOT RUN' THEN 'RUNNING'
                    ELSE previous_exec_task_sts_cte.status
                    END
                WHEN previous_exec_job_sts_cte.status = 'COMPLETED' THEN 'SKIPPED'
                WHEN previous_exec_job_sts_cte.status = 'NOT RUN' THEN 'RUNNING'
                ELSE previous_exec_job_sts_cte.status
                END 
            --If previous batch excution was success , current run is basically RUNNING
            ELSE 'RUNNING'
            END 
        END AS status,

        null,
        CURRENT_USER() as CREATED_BY,
        CURRENT_DATE() as CREATED_DATE,  
        CURRENT_USER() as MODIFIED_BY,
        CURRENT_DATE() as MODIFIED_DATE 
        FROM 
        task_dtls_cte t2,batch_run_dtls_cte t3,job_stats_dtls_cte t4, 
        previous_exec_batch_sts_cte,previous_exec_job_sts_cte,
        previous_exec_task_sts_cte,batch_type_cte

{% endmacro %}