
--Model to load incremental data from STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
		"{{update_pre_data_load_task_run_stats(
			source('helix_analytics_de_premier_proj_raw', 'RAW_ICD10_DIAGNOSIS_CODE_ASSIGNMENTS'),
			this,
			var('batch_name'),
			model.original_file_path,
			''
		)}}","{{ set_query_tagging() }}", "TRUNCATE TABLE IF EXISTS {{ this }}"],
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
 
    RAW_ICD10_DIAGNOSIS_CODE_ASSIGNMENTS.MEDICAL_RECORD AS MEDICAL_RECORD,
    RAW_ICD10_DIAGNOSIS_CODE_ASSIGNMENTS.ICD10_ALL_CODE AS ICD10_ALL_CODE,
    RAW_ICD10_DIAGNOSIS_CODE_ASSIGNMENTS.ICD10_ALL_CLASS AS ICD10_ALL_CLASS,
    RAW_ICD10_DIAGNOSIS_CODE_ASSIGNMENTS.ICD10_ALL_DIAG_POA AS ICD10_ALL_DIAG_POA,
    RAW_ICD10_DIAGNOSIS_CODE_ASSIGNMENTS.ICD10_ALL_POS AS ICD10_ALL_POS,
    RAW_ICD10_DIAGNOSIS_CODE_ASSIGNMENTS.FACILITY_ID AS FACILITY_ID,
    RAW_ICD10_DIAGNOSIS_CODE_ASSIGNMENTS.PATIENT_ID AS PATIENT_ID,
    TO_DATE(RAW_ICD10_DIAGNOSIS_CODE_ASSIGNMENTS.DISCHARGE_DATE, 'YYYY-MM-DD') AS DISCHARGE_DATE,
    RAW_ICD10_DIAGNOSIS_CODE_ASSIGNMENTS.I_O_FLAG AS I_O_FLAG,
    TO_DATE(RAW_ICD10_DIAGNOSIS_CODE_ASSIGNMENTS.ADMIT_DATE, 'YYYY-MM-DD') AS ADMIT_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_ICD10_DIAGNOSIS_CODE_ASSIGNMENTS") }} RAW_ICD10_DIAGNOSIS_CODE_ASSIGNMENTS

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	
