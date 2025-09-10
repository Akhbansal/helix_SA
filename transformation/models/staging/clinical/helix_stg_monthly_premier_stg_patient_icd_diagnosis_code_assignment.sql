-- TRUNCATE & RELOAD 
--Model to load incremental data from STG_AHRQ_PATIENT_SAFETY_INDICATORS90

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PATIENT_ICD_DIAGNOSIS_CODE_ASSIGNMENT',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PATIENT_ICD_DIAGNOSIS_CODE_ASSIGNMENT'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","truncate table  IF EXISTS {{this}} ", "{{ set_query_tagging() }}"],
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
CD_ASSGN.admit_date	AS	ADMIT_DATE	,
CD_ASSGN.discharge_date	AS	DISCHARGE_DATE	,
CD_ASSGN.facility_id	AS	FACILITY_ID	,
CD_ASSGN.icd_class	AS	ICD_CLASS	,
CD_ASSGN.icd_code	AS	ICD_CODE	,
CD_ASSGN.icd_diag_poa	AS	ICD_DIAGNOSIS_POA	,
CD_ASSGN.icd_pos	AS	ICD_POS	,
CD_ASSGN.icd9_derived_ind	AS	ICD9_DERIVED_INDICATOR	,
CD_ASSGN.i_o_flag	AS	i_o_flag	,
CD_ASSGN.medical_record	AS	medical_record	,
CD_ASSGN.patient_id	AS	PATIENT_ID	,

    'PREMIER' AS DATA_SOURCE_NAME,
    CD_ASSGN.MODIFIED_DATE AS MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PATIENT_ICD_DIAGNOSIS_CODE_ASSIGNMENT") }} CD_ASSGN
    

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        