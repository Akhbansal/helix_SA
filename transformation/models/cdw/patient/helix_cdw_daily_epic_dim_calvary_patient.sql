
--Model to load incremental data from DIM_CALVARY_PATIENT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_CALVARY_PATIENT',
    unique_key=['FROM_INST_MRN', 'ADMIT_DATE', 'DISCHARGE_DATE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_CALVARY_PATIENT'),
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
    (SELECT CASE WHEN MAX(CALVARY_PATIENT_KEY)=NULL THEN 1 ELSE MAX(CALVARY_PATIENT_KEY)+1 END AS CALVARY_PATIENT_KEY FROM {{this}}) AS CALVARY_PATIENT_KEY,
    STG_CLARITY_CALVARY_PATIENT.FROM_INSTITUTION AS FROM_INSTITUTION,
    DIM_PATIENT.PATIENT_ID_SK AS PATIENT_ID,
    STG_CLARITY_CALVARY_PATIENT.FROM_INST_MR AS FROM_INST_MRN,
    STG_CLARITY_CALVARY_PATIENT.PATIENT_FULL_NAME AS PATIENT_FULL_NAME,
    STG_CLARITY_CALVARY_PATIENT.BIRTH_SEX AS BIRTH_SEX,
    STG_CLARITY_CALVARY_PATIENT.BIRTHDATE AS BIRTHDATE,
    STG_CLARITY_CALVARY_PATIENT.ADMIT_DATE AS ADMIT_DATE,
    STG_CLARITY_CALVARY_PATIENT.ADMIT_TIME AS ADMIT_TIME,
    DIM_DATE.DATE_KEY AS ADMIT_DATE_KEY,
    STG_CLARITY_CALVARY_PATIENT.DISCHARGE_DATE AS DISCHARGE_DATE,
    STG_CLARITY_CALVARY_PATIENT.DISCHARGE_TIME AS DISCHARGE_TIME,
    DIM_DATE.DATE_KEY AS DISCH_DATE_KEY,
    STG_CLARITY_CALVARY_PATIENT.DISCH_DISPOSITION AS DISCH_DISPOSITION,
    STG_CLARITY_CALVARY_PATIENT.INSURANCE1 AS INSURANCE1,
    STG_CLARITY_CALVARY_PATIENT.INSURANCE2 AS INSURANCE2,
    STG_CLARITY_CALVARY_PATIENT.INSURANCE3 AS INSURANCE3,
    STG_CLARITY_CALVARY_PATIENT.FROM_INST_ACCT AS FROM_INST_ACCT,
    STG_CLARITY_CALVARY_PATIENT.FILENAME AS FILENAME,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_CALVARY_PATIENT.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_calvary_patient") }} STG_CLARITY_CALVARY_PATIENT
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_PATIENT') }} DIM_PATIENT 
	ON STG_CLARITY_CALVARY_PATIENT.FROM_INST_MR = DIM_PATIENT.MRN
	LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_DATE') }} DIM_DATE 
	ON DIM_DATE.ACTUAL_DATE = STG_CLARITY_CALVARY_PATIENT.ADMIT_DATE
	LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_DATE') }} DIM_DATE_1 
	ON DIM_DATE_1.ACTUAL_DATE = STG_CLARITY_CALVARY_PATIENT.DISCHARGE_DATE
	

{% if is_incremental() %}
    WHERE STG_CLARITY_CALVARY_PATIENT.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_CALVARY_PATIENT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        