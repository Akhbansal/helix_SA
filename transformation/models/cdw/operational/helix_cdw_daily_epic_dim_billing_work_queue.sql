
--Model to load incremental data from DIM_BILLING_WORK_QUEUE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_BILLING_WORK_QUEUE',
    unique_key='NATIVE_WORK_QUEUE_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_BILLING_WORK_QUEUE'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","{{ set_query_tagging() }}"],
    post_hook=[
    "{{ update_last_updated_timestamp(this,model.original_file_path) }}",
    "{{update_post_data_load_task_run_stats(
        this,
        var('batch_name'),
        model.original_file_path,
        'COMPLETED',
        'NA',
        var('where_clause_source_col_name')
    )}}"
    ]
)}}


        
SELECT 
    STG_CLARITY_BILLING_WORK_QUEUE.WORK_QUEUE_ID_SK AS WORK_QUEUE_ID_SK,
    STG_CLARITY_BILLING_WORK_QUEUE.NATIVE_WORK_QUEUE_ID AS NATIVE_WORK_QUEUE_ID,
    STG_CLARITY_BILLING_WORK_QUEUE.WORK_QUEUE_NAME AS WORK_QUEUE_NAME,
    STG_CLARITY_BILLING_WORK_QUEUE.WORK_QUEUE_STATUS AS WORK_QUEUE_STATUS,
    STG_CLARITY_BILLING_WORK_QUEUE.WORK_QUEUE_PROCESS_TYPE AS WORK_QUEUE_PROCESS_TYPE,
    STG_CLARITY_BILLING_WORK_QUEUE.WORK_QUEUE_TYPE_ID AS WORK_QUEUE_TYPE_ID,
    STG_CLARITY_BILLING_WORK_QUEUE.WORK_QUEUE_WORKFLOW AS WORK_QUEUE_WORKFLOW,
    STG_CLARITY_BILLING_WORK_QUEUE.WORK_QUEUE_OWNING_AREA AS WORK_QUEUE_OWNING_AREA,
    STG_CLARITY_BILLING_WORK_QUEUE.PARENT_WORK_QUEUE_ID AS PARENT_WORK_QUEUE_ID,
    STG_CLARITY_BILLING_WORK_QUEUE.SUPERVISOR_USER_ID AS SUPERVISOR_USER_ID,
    STG_CLARITY_BILLING_WORK_QUEUE.PRIMARY_USER_ID AS PRIMARY_USER_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_BILLING_WORK_QUEUE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_billing_work_queue") }} STG_CLARITY_BILLING_WORK_QUEUE
    

{% if is_incremental() %}
    WHERE STG_CLARITY_BILLING_WORK_QUEUE.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_BILLING_WORK_QUEUE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        