
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_ENCOUNTER',
    schema = 'STG_EPIC_CLARITY',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_EPIC_CLARITY_ENCOUNTER'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}"],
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
    RAW_EPIC_CLARITY_ENCOUNTER.APPT_CANCEL_DATE AS APPT_CANCEL_DATE,
    RAW_EPIC_CLARITY_ENCOUNTER.APPT_MADE_DATE AS APPT_MADE_DATE,
    RAW_EPIC_CLARITY_ENCOUNTER.APPT_PRC_ID AS APPT_PRC_ID,
    RAW_EPIC_CLARITY_ENCOUNTER.APPT_STATUS_C AS APPT_STATUS_C,
    RAW_EPIC_CLARITY_ENCOUNTER.APPT_TIME AS APPT_TIME,
    RAW_EPIC_CLARITY_ENCOUNTER.CANCEL_REASON_C AS CANCEL_REASON_C,
    RAW_EPIC_CLARITY_ENCOUNTER.DEPARTMENT_ID AS DEPARTMENT_ID,
    RAW_EPIC_CLARITY_ENCOUNTER.ENC_TYPE_C AS ENC_TYPE_C,
    RAW_EPIC_CLARITY_ENCOUNTER.PAT_ENC_CSN_ID AS PAT_ENC_CSN_ID,
    RAW_EPIC_CLARITY_ENCOUNTER.PAT_ID AS PAT_ID,
    RAW_EPIC_CLARITY_ENCOUNTER.SERV_AREA_ID AS SERV_AREA_ID,
    RAW_EPIC_CLARITY_ENCOUNTER.SRC_UPDATE_DT_CR_STAT_ALTER AS SRC_UPDATE_DT_CR_STAT_ALTER,
    RAW_EPIC_CLARITY_ENCOUNTER.SRC_UPDATE_DT_PAT_ENC AS SRC_UPDATE_DT_PAT_ENC,
    RAW_EPIC_CLARITY_ENCOUNTER.VISIT_PROV_ID AS VISIT_PROV_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_EPIC_CLARITY_ENCOUNTER.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_EPIC_CLARITY_ENCOUNTER") }} RAW_EPIC_CLARITY_ENCOUNTER
    

{% if is_incremental() %}
    WHERE RAW_EPIC_CLARITY_ENCOUNTER.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_ENCOUNTER.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
    
{% endif %}

        