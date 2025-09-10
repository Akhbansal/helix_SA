--Model to load incremental data from STG_CLARITY_ZC_RACE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_ZC_RACE',
    unique_key='NATIVE_RACE_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_ZC_PATIENT_RACE'),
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
    RAW_ZC_PATIENT_RACE.PATIENT_RACE_C AS NATIVE_RACE_ID,
    RAW_ZC_PATIENT_RACE.NAME AS RACE_DESCRIPTION,
    RAW_ZC_PATIENT_RACE.PATIENT_RACE_C AS NATIVE_EPIC_RACE_ID,
    RAW_ZC_PATIENT_RACE.ABBR AS NATIVE_EPIC_ABBREVIATION,
    RAW_ZC_REGADDL_PAT_1.REGADDL_PAT_1_C AS NATIVE_GRANULAR_RACE_ID,
    RAW_ZC_REGADDL_PAT_1.NAME AS GRANULAR_RACE_DESC,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_ZC_PATIENT_RACE") }} RAW_ZC_PATIENT_RACE
    LEFT JOIN {{ source("helix_analytics_de_proj_raw", "RAW_ZC_REGADDL_PAT_1") }} RAW_ZC_REGADDL_PAT_1 
	ON RAW_ZC_REGADDL_PAT_1.ABBR = RAW_ZC_PATIENT_RACE.ABBR
	

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_ZC_PATIENT_RACE.PATIENT_RACE_C) = lower(C.NATIVE_RACE_ID))
    AND  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}