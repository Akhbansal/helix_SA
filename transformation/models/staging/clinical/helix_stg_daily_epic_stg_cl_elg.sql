
--Model to load incremental data from STG_CL_ELG

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CL_ELG',
    unique_key='ALLERGEN_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CL_ELG'),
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
    RAW_CL_ELG.ALLERGEN_ID AS ALLERGEN_ID,
    RAW_CL_ELG.POTENTIAL_INACT_YN AS POTENTIAL_INACT_YN,
    RAW_CL_ELG.IMPORTED_ALG_NAME AS IMPORTED_ALG_NAME,
    RAW_CL_ELG.PROTECT_NAME_YN AS PROTECT_NAME_YN,
    RAW_CL_ELG.COMMON_YN AS COMMON_YN,
    RAW_CL_ELG.SORT_PRIORITY AS SORT_PRIORITY,
    RAW_CL_ELG.LAST_IMP_UPD_I_DTTM AS LAST_IMP_UPD_I_DTTM,
    RAW_CL_ELG.REPLACE_ALLERGEN_ID AS REPLACE_ALLERGEN_ID,
    RAW_CL_ELG.VEN_IMPORT_STATUS_C AS VEN_IMPORT_STATUS_C,
    RAW_CL_ELG.VEN_REPL_ALRGY_ID AS VEN_REPL_ALRGY_ID,
    RAW_CL_ELG.PROTECT_IS_COMMON_YN AS PROTECT_IS_COMMON_YN,
    RAW_CL_ELG.ALLERGEN_NAME AS ALLERGEN_NAME,
    RAW_CL_ELG.RECORD_STATE_C AS RECORD_STATE_C,
    RAW_CL_ELG.ALRGY_ABSENCE_YN AS ALRGY_ABSENCE_YN,
    RAW_CL_ELG.USER_DEFINED_YN AS USER_DEFINED_YN,
    RAW_CL_ELG.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    RAW_CL_ELG.RECORD_STATE_NAME AS RECORD_STATE_NAME,
    RAW_CL_ELG.EDIT_NAME AS EDIT_NAME,
    RAW_CL_ELG.ALLERGEN_TYPE_C AS ALLERGEN_TYPE_C,
    RAW_CL_ELG.INTRACTN_FWD_ID AS INTRACTN_FWD_ID,
    RAW_CL_ELG.MED_INTRCT_LINK AS MED_INTRCT_LINK,
    RAW_CL_ELG.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_CL_ELG.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,

    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_SA.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CL_ELG") }} RAW_CL_ELG
    
{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_CL_ELG.ALLERGY_ID) = lower(C.ALLERGY_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}