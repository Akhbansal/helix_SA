
--Model to load incremental data from STG_ALLERGY_HX

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_ALLERGY_HX',
    unique_key=['PROBLEM_LIST_ID','LINE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_ALLERGY_HX'),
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
    RAW_ALLERGY_HX.PROBLEM_LIST_ID AS PROBLEM_LIST_ID,
    RAW_ALLERGY_HX.LINE AS LINE,
    RAW_ALLERGY_HX.PAT_ID AS PAT_ID,
    RAW_ALLERGY_HX.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_ALLERGY_HX.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_ALLERGY_HX.HX_ALLERGEN_ID AS HX_ALLERGEN_ID,
    RAW_ALLERGY_HX.HX_DESC AS HX_DESC,
    RAW_ALLERGY_HX.HX_REACTION_COMMENT AS HX_REACTION_COMMENT,
    RAW_ALLERGY_HX.HX_NOTED_DATE AS HX_NOTED_DATE,
    RAW_ALLERGY_HX.HX_STATUS_C AS HX_STATUS_C,
    RAW_ALLERGY_HX.HX_ENTRY_DATE AS HX_ENTRY_DATE,
    RAW_ALLERGY_HX.HX_ENTRY_USER_ID AS HX_ENTRY_USER_ID,
    RAW_ALLERGY_HX.HX_ALLERGY_TYPE_C AS HX_ALLERGY_TYPE_C,
    RAW_ALLERGY_HX.HX_SEVERITY_C AS HX_SEVERITY_C,
    RAW_ALLERGY_HX.ALRGY_HX_DLT_RSN_C AS ALRGY_HX_DLT_RSN_C,
    RAW_ALLERGY_HX.ALRGY_HX_DLT_CMT AS ALRGY_HX_DLT_CMT,
    RAW_ALLERGY_HX.CONTRA_EXP_HX_DT AS CONTRA_EXP_HX_DT,
    RAW_ALLERGY_HX.ALRGY_HX_ENTRY_DTTM AS ALRGY_HX_ENTRY_DTTM,
    RAW_ALLERGY_HX.ALRGY_HX_ENTRY_UTC_DTTM AS ALRGY_HX_ENTRY_UTC_DTTM,
    RAW_ALLERGY_HX.ALLERGY_HX_CERTAINTY_C AS ALLERGY_HX_CERTAINTY_C,
    RAW_ALLERGY_HX.ALLERGY_HX_SOURCE_C AS ALLERGY_HX_SOURCE_C,
    RAW_ALLERGY_HX.ALLERGY_HX_PAT_CSN AS ALLERGY_HX_PAT_CSN,
    RAW_ALLERGY_HX.ALRGY_HX_EST_START_DATE_VAL AS ALRGY_HX_EST_START_DATE_VAL,
    RAW_ALLERGY_HX.ALRGY_HX_NOTED_DATE_ACCURACY_C AS ALRGY_HX_NOTED_DATE_ACCURACY_C,
    RAW_ALLERGY_HX.ALLERGY_HX_REACTION AS ALLERGY_HX_REACTION,
    RAW_ALLERGY_HX.HX_ALLERGY_TYPE_C AS ALLERGEN_TYPE_C,
    RAW_ALLERGY_HX.LAST_MODIFIED_DATE,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_ALLERGY_HX") }} RAW_ALLERGY_HX
    

{% if is_incremental() %}
    WHERE LAST_MODIFIED_DATE > (select COALESCE(max(STG_ALLERGY_HX.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
