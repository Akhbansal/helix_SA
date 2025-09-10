
--Model to load incremental data from DIM_PATIENT_BASE_CLASS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_PATIENT_BASE_CLASS',
    unique_key='NATIVE_PATIENT_BASE_CLASS_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_ACCT_BASECLS_HA'),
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
            (SELECT MAX(PATIENT_BASE_CLASS_ID_SK) 
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT_BASE_CLASS')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY INTERNAL_ID) AS PATIENT_BASE_CLASS_ID_SK,
    STG_ZC_ACCT_BASECLS_HA.INTERNAL_ID AS NATIVE_PATIENT_BASE_CLASS_ID,
    STG_ZC_ACCT_BASECLS_HA.ABBR AS PATIENT_BASE_CLASS_ABBREVIATION,
    STG_ZC_ACCT_BASECLS_HA.ACCT_BASECLS_HA_C AS PATIENT_BASE_CLASS_CODE,
    STG_ZC_ACCT_BASECLS_HA.NAME AS PATIENT_BASE_CLASS_DESCRIPTION, 
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_zc_acct_basecls_ha") }} STG_ZC_ACCT_BASECLS_HA
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_ZC_ACCT_BASECLS_HA.INTERNAL_ID) = lower(C.NATIVE_PATIENT_BASE_CLASS_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        