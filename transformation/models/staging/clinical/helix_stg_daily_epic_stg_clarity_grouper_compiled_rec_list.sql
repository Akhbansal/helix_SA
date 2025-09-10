
--Model to load incremental data from STG_CLARITY_GROUPER_COMPILED_REC_LIST

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_GROUPER_COMPILED_REC_LIST',
    unique_key='COMPILED_GROUPER_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_GROUPER_COMPILED_REC_LIST'),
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
    RAW_GROUPER_COMPILED_REC_LIST.COMPILED_GROUPER_ID AS COMPILED_GROUPER_ID,
    RAW_GROUPER_COMPILED_REC_LIST.LINE AS LINE,
    RAW_GROUPER_COMPILED_REC_LIST.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_GROUPER_COMPILED_REC_LIST.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_GROUPER_COMPILED_REC_LIST.GROUPER_RECORDS_VARCHAR_ID AS GROUPER_RECORDS_VARCHAR_ID,
    RAW_GROUPER_COMPILED_REC_LIST.GROUPER_RECORDS_NUMERIC_ID AS GROUPER_RECORDS_NUMERIC_ID,
    RAW_GROUPER_COMPILED_REC_LIST.BASE_GROUPER_ID AS BASE_GROUPER_ID,
    RAW_GROUPER_COMPILED_REC_LIST.COMPILED_CONTEXT AS COMPILED_CONTEXT,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_GROUPER_COMPILED_REC_LIST.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_GROUPER_COMPILED_REC_LIST") }} RAW_GROUPER_COMPILED_REC_LIST
    

{% if is_incremental() %}
    WHERE RAW_GROUPER_COMPILED_REC_LIST.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_GROUPER_COMPILED_REC_LIST.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        