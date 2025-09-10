{% macro update_pre_data_load_batch_run_stats(batch_name) %} 

        {{ log("Auditing Entries for BATCH_RUN_STATS before batch starts..... ", info=True) }}       

    {% set query %}

      --closure to orphaned stats entries
        --check for any open status task, job or batch. Close it with failur so that current execution can proceed.
        --Task will have reason as orphaned
        UPDATE {{ source('helix_analytics_de_proj_audit', 'TASK_RUN_STATS') }} t2-- table details in sources.yml
        SET 
        LOAD_END_TIME  = current_timestamp(),
        STATUS = 'FAILED',
        ERROR_MSG = 'ORPHANED' , 
        MODIFIED_BY = CURRENT_USER(),
        MODIFIED_DATE = CURRENT_DATE()
         FROM (
            --finding task details with running status execution id from previous execution(orphaned execution)
            with batch_dtls_cte AS (
                SELECT  A.batch_id,A.execution_run_id,A.BATCH_START_TIME
                FROM
                {{ source('helix_analytics_de_proj_audit', 'BATCH_RUN_STATS') }} A
                JOIN
                {{ source('helix_analytics_de_proj_audit', 'BATCH_METADATA') }} B
                ON A.batch_id = B.batch_id
                where B.batch_name = '{{ batch_name }}' 
            ),
            btch_rnk as (select *,ROW_NUMBER() OVER (ORDER BY BATCH_START_TIME DESC) as rn from batch_dtls_cte)
            select * from  btch_rnk where  rn=1
         ) as t1        
         WHERE t2.execution_run_id = t1.execution_run_id and status='RUNNING';


        UPDATE {{ source('helix_analytics_de_proj_audit', 'JOB_RUN_STATS') }} t2 -- table details in sources.yml
        SET 
        JOB_END_TIME  = current_timestamp(),
        STATUS = 'FAILED',
        MODIFIED_BY = CURRENT_USER(),
        MODIFIED_DATE = CURRENT_DATE()
         FROM (
            --finding job  details with running status execution id from previous execution(orphaned execution)
            with batch_dtls_cte AS (
                SELECT  A.batch_id,A.execution_run_id,A.BATCH_START_TIME
                FROM
                {{ source('helix_analytics_de_proj_audit', 'BATCH_RUN_STATS') }} A
                JOIN
                {{ source('helix_analytics_de_proj_audit', 'BATCH_METADATA') }} B
                ON A.batch_id = B.batch_id
                where B.batch_name = '{{ batch_name }}' 
            ),
            btch_rnk as (select *,ROW_NUMBER() OVER (ORDER BY BATCH_START_TIME DESC) as rn from batch_dtls_cte)
            select * from  btch_rnk where  rn=1
         ) as t1        
         WHERE t2.execution_run_id = t1.execution_run_id and status='RUNNING';


        UPDATE {{ source('helix_analytics_de_proj_audit', 'BATCH_RUN_STATS') }} t2 -- table details in sources.yml
        SET 
        BATCH_END_TIME  = current_timestamp(),
        STATUS = 'FAILED',
        MODIFIED_BY = CURRENT_USER(),
        MODIFIED_DATE = CURRENT_DATE()
         FROM (
            with batch_dtls_cte AS (
                SELECT  A.batch_id,A.execution_run_id,A.BATCH_START_TIME
                FROM
                {{ source('helix_analytics_de_proj_audit', 'BATCH_RUN_STATS') }} A
                JOIN
                {{ source('helix_analytics_de_proj_audit', 'BATCH_METADATA') }} B
                ON A.batch_id = B.batch_id
                where B.batch_name = '{{ batch_name }}' 
            ),
            btch_rnk as (select *,ROW_NUMBER() OVER (ORDER BY BATCH_START_TIME DESC) as rn from batch_dtls_cte)
            select * from  btch_rnk where  rn=1
         ) as t1        
         WHERE t2.execution_run_id = t1.execution_run_id and status='RUNNING';


    INSERT INTO {{ source('helix_analytics_de_proj_audit', 'BATCH_RUN_STATS') }}
        --DA_HELIX_DB_TEST.HELIX_AUDIT.BATCH_RUN_STATS
    with batch_dtls_cte AS (
        SELECT distinct batch_id as batch_id from 
        {{ source('helix_analytics_de_proj_audit', 'BATCH_METADATA') }}
        --DA_HELIX_DB_TEST.HELIX_AUDIT.BATCH_METADATA
            where batch_name = '{{ batch_name }}'
    )
        SELECT 
        HEX_ENCODE(current_timestamp()) AS  execution_run_id, --current timestamp
        -- '{{ invocation_id }}' AS  execution_run_id,
        t1.batch_id as batch_id,
        current_timestamp as batch_start_time,
        null,
        'RUNNING' as status,
        CURRENT_USER() as CREATED_BY,
        CURRENT_DATE() as CREATED_DATE,  
        CURRENT_USER() as MODIFIED_BY,
        CURRENT_DATE() as MODIFIED_DATE 
        from batch_dtls_cte t1
     {% endset %}

     --calling the macro query to insert the status of a batch
     {% do run_query(query) %}
{% endmacro %}