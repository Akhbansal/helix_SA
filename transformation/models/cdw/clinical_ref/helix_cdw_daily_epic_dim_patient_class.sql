
--Model to load incremental data from DIM_PATIENT_CLASS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_PATIENT_CLASS',
    unique_key='NATIVE_PATIENT_CLASS_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_PAT_CLASS'),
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



SELECT COALESCE(
        (SELECT MAX(PATIENT_CLASS_ID_SK) FROM {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT_CLASS')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY STG_ZC_PAT_CLASS.ADT_PAT_CLASS_C) AS PATIENT_CLASS_ID_SK,
    STG_ZC_PAT_CLASS.ADT_PAT_CLASS_C AS NATIVE_PATIENT_CLASS_ID,
    STG_ZC_PAT_CLASS.NAME AS PATIENT_CLASS_DESCRIPTION,
    STG_ZC_PAT_CLASS.ABBR AS PATIENT_CLASS_ABBREVIATION,
    NULL AS PATIENT_BASE_CLASS_ID,
    NULL AS NATIVE_PATIENT_BASE_CLASS_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_zc_pat_class") }} STG_ZC_PAT_CLASS
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_ZC_PAT_CLASS.ADT_PAT_CLASS_C) = lower(C.NATIVE_PATIENT_CLASS_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        