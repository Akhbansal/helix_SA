
--Model to load incremental data from STG_CLARITY_RES_VLD_AUDIT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_RES_VLD_AUDIT',
    unique_key='RESULT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_RES_VLD_AUDIT'),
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
    RAW_RES_VLD_AUDIT.RESULT_ID AS RESULT_ID,
    RAW_RES_VLD_AUDIT.RES_TYPE_ID AS RES_TYPE_ID,
    RAW_RES_VLD_AUDIT.LINE AS LINE,
    RAW_RES_VLD_AUDIT.LAB_ID AS LAB_ID,
    RAW_RES_VLD_AUDIT.RES_SPECIMEN_ID AS RES_SPECIMEN_ID,
    RAW_RES_VLD_AUDIT.RES_VLD_STATUS_C AS RES_VLD_STATUS_C,
    RAW_RES_VLD_AUDIT.RES_UNVLD_RSN_C AS RES_UNVLD_RSN_C,
    RAW_RES_VLD_AUDIT.RES_VLD_USER AS RES_VLD_USER,
    RAW_RES_VLD_AUDIT.RES_VLD_INSTANT AS RES_VLD_INSTANT,
    RAW_RES_VLD_AUDIT.RES_UNVLD_RSLT AS RES_UNVLD_RSLT,
    RAW_RES_VLD_AUDIT.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_RES_VLD_AUDIT.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_RES_VLD_AUDIT.RES_UNVLD_RSN_COM AS RES_UNVLD_RSN_COM,
    RAW_RES_VLD_AUDIT.RES_VERIFY_UTC_DTTM AS RES_VERIFY_UTC_DTTM,
    RAW_RES_VLD_AUDIT.RES_UNVLD_RESULT_ID AS RES_UNVLD_RESULT_ID,
    RAW_RES_VLD_AUDIT.UNVALIDATION_TYPE_C AS UNVALIDATION_TYPE_C,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_RES_VLD_AUDIT.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_RES_VLD_AUDIT") }} RAW_RES_VLD_AUDIT
    

{% if is_incremental() %}
    WHERE RAW_RES_VLD_AUDIT.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_RES_VLD_AUDIT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        