
--Model to load incremental data from STG_CLARITY_EMP_HB_SA

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_EMP_HB_SA',
    unique_key=['USER_ID','LINE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_EMP_HB_SA'),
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
    RAW_CLARITY_EMP_HB_SA.USER_ID AS USER_ID,
    RAW_CLARITY_EMP_HB_SA.LINE AS LINE,
    RAW_CLARITY_EMP_HB_SA.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_CLARITY_EMP_HB_SA.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_CLARITY_EMP_HB_SA.HB_SERVICE_AREA_ID AS HB_SERVICE_AREA_ID,
    RAW_CLARITY_EMP_HB_SA.HB_SA_USER_CLASS_ID AS HB_SA_USER_CLASS_ID,
    RAW_CLARITY_EMP_HB_SA.HB_FAC_C AS HB_FAC_C,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_EMP_HB_SA.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_EMP_HB_SA") }} RAW_CLARITY_EMP_HB_SA
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_EMP_HB_SA.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_EMP_HB_SA.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        