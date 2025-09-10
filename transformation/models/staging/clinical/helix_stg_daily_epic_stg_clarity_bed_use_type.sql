
--Model to load incremental data from STG_CLARITY_BED_USE_TYPE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_BED_USE_TYPE',
    unique_key='BED_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CL_BED_USE_TYPE'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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
    RAW_CL_BED_USE_TYPE.BED_ID AS BED_ID,
    RAW_CL_BED_USE_TYPE.LINE AS LINE,
    RAW_CL_BED_USE_TYPE.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_CL_BED_USE_TYPE.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_CL_BED_USE_TYPE.BED_USE_PRIORITY AS BED_USE_PRIORITY,
    RAW_CL_BED_USE_TYPE.BED_USE_C AS BED_USE_C,
    'EPIC' AS DATA_SOURCE_NAME,
    sysdate() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CL_BED_USE_TYPE") }} RAW_CL_BED_USE_TYPE
    
{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_CL_BED_USE_TYPE.BED_ID) = lower(C.BED_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        