
--Model to load incremental data from STG_CLARITY_LAB_CASE_INFO

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_LAB_CASE_INFO', 
    unique_key='REQUISITION_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_LAB_CASE_INFO'),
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
    RAW_LAB_CASE_INFO.REQUISITION_ID AS REQUISITION_ID,
    RAW_LAB_CASE_INFO.LINE AS LINE,
    RAW_LAB_CASE_INFO.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_LAB_CASE_INFO.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_LAB_CASE_INFO.CASE_TYPE_ID AS CASE_TYPE_ID,
    RAW_LAB_CASE_INFO.CASE_NUM AS CASE_NUM,
    RAW_LAB_CASE_INFO.AP_CASE_STATUS_C AS AP_CASE_STATUS_C,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_LAB_CASE_INFO.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM 
    {{ source("helix_analytics_de_proj_raw", "RAW_LAB_CASE_INFO") }} RAW_LAB_CASE_INFO
    

{% if is_incremental() %}
    WHERE RAW_LAB_CASE_INFO.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_LAB_CASE_INFO.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }} 
{% endif %}
 
        