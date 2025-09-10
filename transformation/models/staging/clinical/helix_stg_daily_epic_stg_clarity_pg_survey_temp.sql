
--Model to load incremental data from STG_CLARITY_PG_SURVEY_TEMP

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PG_SURVEY_TEMP',
    unique_key='PATIENT_LEVEL_DATA_KEY',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_PG_SURVEY_TEMP'),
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
    RAW_CLARITY_PG_SURVEY_TEMP.PATIENT_LEVEL_DATA_KEY AS PATIENT_LEVEL_DATA_KEY,
    RAW_CLARITY_PG_SURVEY_TEMP.SURVEY_ID AS SURVEY_ID,
    RAW_CLARITY_PG_SURVEY_TEMP.DIS_DATE AS DIS_DATE,
    RAW_CLARITY_PG_SURVEY_TEMP.ACCTNO AS ACCTNO,
    RAW_CLARITY_PG_SURVEY_TEMP.ENCNO AS ENCNO,
    RAW_CLARITY_PG_SURVEY_TEMP.MEDREC AS MEDREC,
    RAW_CLARITY_PG_SURVEY_TEMP.EDW_PATIENTID AS EDW_PATIENTID,
    RAW_CLARITY_PG_SURVEY_TEMP.EDW_ENC_PATIENTID AS EDW_ENC_PATIENTID,
    RAW_CLARITY_PG_SURVEY_TEMP.EDW_ACCT_PATIENTID AS EDW_ACCT_PATIENTID,
    RAW_CLARITY_PG_SURVEY_TEMP.EDW_ENC_MRN AS EDW_ENC_MRN,
    RAW_CLARITY_PG_SURVEY_TEMP.EDW_ACCT_MRN AS EDW_ACCT_MRN,
    RAW_CLARITY_PG_SURVEY_TEMP.EDW_ENC_INPATIENTID AS EDW_ENC_INPATIENTID,
    RAW_CLARITY_PG_SURVEY_TEMP.EDW_ACCT_INPATIENTID AS EDW_ACCT_INPATIENTID,
    RAW_CLARITY_PG_SURVEY_TEMP.EDW_ENC_DIS_DATE AS EDW_ENC_DIS_DATE,
    RAW_CLARITY_PG_SURVEY_TEMP.EDW_ACCT_DIS_DATE AS EDW_ACCT_DIS_DATE,
    RAW_CLARITY_PG_SURVEY_TEMP.SURVEY_SERVICE AS SURVEY_SERVICE,
    RAW_CLARITY_PG_SURVEY_TEMP.REC_DATE AS REC_DATE,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_PG_SURVEY_TEMP.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_PG_SURVEY_TEMP") }} RAW_CLARITY_PG_SURVEY_TEMP
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_PG_SURVEY_TEMP.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_PG_SURVEY_TEMP.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        