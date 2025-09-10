
--Model to load incremental data from STG_CALVARY_PATIENT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CALVARY_PATIENT',
    unique_key=['FROM_INST_MR', 'ADMIT_DATE', 'DISCHARGE_DATE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_calvary', 'RAW_CALVARY_MONTE_DIS'),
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
    RAW_CALVARY_MONTE_DIS.FROM_INSTITUTION AS FROM_INSTITUTION,
    RAW_CALVARY_MONTE_DIS.FROM_INST_MR AS FROM_INST_MR,
    RAW_CALVARY_MONTE_DIS.PATIENT_FULL_NAME AS PATIENT_FULL_NAME,
    RAW_CALVARY_MONTE_DIS.BIRTH_SEX AS BIRTH_SEX,
    RAW_CALVARY_MONTE_DIS.BIRTHDATE AS BIRTHDATE,
    RAW_CALVARY_MONTE_DIS.ADMITDATE AS ADMIT_DATE,
    RAW_CALVARY_MONTE_DIS.ADMIT_TIME AS ADMIT_TIME,
    RAW_CALVARY_MONTE_DIS.DISCHARGEDATE AS DISCHARGE_DATE,
    RAW_CALVARY_MONTE_DIS.DISCHARGE_TIME AS DISCHARGE_TIME,
    RAW_CALVARY_MONTE_DIS.DISCH_DISPOSITION AS DISCH_DISPOSITION,
    RAW_CALVARY_MONTE_DIS.INSURANCE1 AS INSURANCE1,
    RAW_CALVARY_MONTE_DIS.INSURANCE2 AS INSURANCE2,
    RAW_CALVARY_MONTE_DIS.INSURANCE3 AS INSURANCE3,
    RAW_CALVARY_MONTE_DIS.FROM_INST_ACCT AS FROM_INST_ACCT,
    RAW_CALVARY_MONTE_DIS.SOURCE_FILE_NAME AS FILENAME,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CALVARY_MONTE_DIS.SOURCE_LAST_MODIFIED_UTC AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_calvary", "RAW_CALVARY_MONTE_DIS") }} RAW_CALVARY_MONTE_DIS


{% if is_incremental() %}
    WHERE RAW_CALVARY_MONTE_DIS.SOURCE_LAST_MODIFIED_UTC > (select COALESCE(max(STG_CLARITY_CALVARY_PATIENT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        