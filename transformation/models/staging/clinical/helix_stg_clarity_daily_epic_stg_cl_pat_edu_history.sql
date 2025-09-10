
--Model to load incremental data from STG_CLARITY_CL_PAT_EDU_HISTORY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CL_PAT_EDU_HISTORY',
    unique_key='PED_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CL_PAT_EDU_HISTORY'),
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
    RAW_CLARITY_CL_PAT_EDU_HISTORY.PED_ID AS PED_ID,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.LINE AS LINE,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.PAT_HX_KEY AS PAT_HX_KEY,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.PAT_HX_TOPIC_ID AS PAT_HX_TOPIC_ID,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.PAT_HX_POINT_ID AS PAT_HX_POINT_ID,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.PAT_HX_STATUS_C AS PAT_HX_STATUS_C,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.PAT_HX_INS AS PAT_HX_INS,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.PAT_HX_USER_ID AS PAT_HX_USER_ID,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.PAT_HX_RSN_C AS PAT_HX_RSN_C,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.PAT_HX_EPTCSN AS PAT_HX_EPTCSN,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.HX_POINT_IED_ID AS HX_POINT_IED_ID,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.HX_MY_POINT_HNO_ID AS HX_MY_POINT_HNO_ID,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.HX_MY_POINT_HNO_DA AS HX_MY_POINT_HNO_DA,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.PAT_HIST_TITLE_DAT AS PAT_HIST_TITLE_DAT,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.PAT_HIST_TOPIC_DAT AS PAT_HIST_TOPIC_DAT,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.PAT_HIST_POINT_DAT AS PAT_HIST_POINT_DAT,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.HX_FIRST_DOSE_MEDICATION_ID AS HX_FIRST_DOSE_MEDICATION_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_CL_PAT_EDU_HISTORY.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CL_PAT_EDU_HISTORY") }} RAW_CLARITY_CL_PAT_EDU_HISTORY
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_CL_PAT_EDU_HISTORY.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_CL_PAT_EDU_HISTORY.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        