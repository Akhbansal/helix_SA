
--Model to load incremental data from STG_CLARITY_BED

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_BED',
    unique_key="BED_CSN_ID",
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_BED'),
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
    RAW_CLARITY_BED.BED_CSN_ID AS BED_CSN_ID,
    RAW_CLARITY_BED.BED_ID AS BED_ID,
    RAW_CLARITY_BED.BED_CONT_DATE_REAL AS BED_CONT_DATE_REAL,
    RAW_CLARITY_BED.BED_LABEL AS BED_LABEL,
    RAW_CLARITY_BED.RECORD_STATE AS RECORD_STATE,
    RAW_CLARITY_BED.CONTACT_DATE AS CONTACT_DATE,
    RAW_CLARITY_BED.ROOM_ID AS ROOM_ID,
    RAW_CLARITY_BED.TELEPHONE_NUMBER AS TELEPHONE_NUMBER,
    RAW_CLARITY_BED.CENSUS_INCLUSN_YN AS CENSUS_INCLUSN_YN,
    RAW_CLARITY_BED.BED_STATUS_C AS BED_STATUS_C,
    RAW_CLARITY_BED.POOL_BED_YN AS POOL_BED_YN,
    RAW_CLARITY_BED.END_CONT_DATE_REAL AS END_CONT_DATE_REAL,
    RAW_CLARITY_BED.ACCOMMODATION_C AS ACCOMMODATION_C,
    RAW_CLARITY_BED.SVC_PRIORITY_C AS SVC_PRIORITY_C,
    RAW_CLARITY_BED.DFLT_SVC_PRI_C AS DFLT_SVC_PRI_C,
    RAW_CLARITY_BED.ADDL_FLAG_C AS ADDL_FLAG_C,
    RAW_CLARITY_BED.EVS_OPT_OUT_YN AS EVS_OPT_OUT_YN,
    RAW_CLARITY_BED.PERIOPERATIVE_YN AS PERIOPERATIVE_YN,
    RAW_CLARITY_BED.ED_HOLD_YN AS ED_HOLD_YN,
    RAW_CLARITY_BED.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_CLARITY_BED.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_CLARITY_BED.ED_HOLD_EX_DTTM AS ED_HOLD_EX_DTTM,
    RAW_CLARITY_BED.ED_HOLD_ARR_MODE_C AS ED_HOLD_ARR_MODE_C,
    RAW_CLARITY_BED.ED_HOLD_CREATE_DTTM AS ED_HOLD_CREATE_DTTM,
    RAW_CLARITY_BED.HAAG_INCLUDE_C AS HAAG_INCLUDE_C,
    RAW_CLARITY_BED.IVR_NAME AS IVR_NAME,
    RAW_CLARITY_BED.IS_BUNK_C AS IS_BUNK_C,
    RAW_CLARITY_BED.LEVEL_OF_CARE_GROUPER_C AS LEVEL_OF_CARE_GROUPER_C,
    RAW_CLARITY_BED.SERVICE_GROUPER_C AS SERVICE_GROUPER_C,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_BED.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_BED") }} RAW_CLARITY_BED
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_BED.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_BED.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

