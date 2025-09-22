
--Model to load incremental data from FACT_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE',
    unique_key='ICD10DX_CODE_ASSIGNMENTS_ID_SK',
    pre_hook=["{{ get_materialization() }}",
		"{{update_pre_data_load_task_run_stats(
			source('helix_analytics_de_proj_stg', 'STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE'),
			this,
			var('batch_name'),
			model.original_file_path,
			var('where_clause_source_col_name')
		)}}","{{ set_query_tagging() }}",
        "DELETE from {{this}} where discharge_date >= (select MIN(DISCHARGE_DATE) AS MIN_DISCH_DT_DEL
        FROM  {{ source('helix_analytics_de_proj_stg', 'STG_CORE_PATIENT_ELEMENT') }}  )
        AND discharge_date <= (select LAST_DAY(MAX(DISCHARGE_DATE)) AS MAX_DISCH_DT_DEL 
        FROM  {{ source('helix_analytics_de_proj_stg', 'STG_CORE_PATIENT_ELEMENT') }}  ) ","{{ set_query_tagging() }}"],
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
    
    (SELECT CASE 
        WHEN MAX(ICD10DX_CODE_ASSIGNMENTS_ID_SK) IS NULL THEN 1 
        ELSE MAX(ICD10DX_CODE_ASSIGNMENTS_ID_SK) + 1 
        END AS ICD10DX_CODE_ASSIGNMENTS_ID_SK FROM {{this}}) AS ICD10DX_CODE_ASSIGNMENTS_ID_SK,

    STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE.MEDICAL_RECORD as MRN,
    STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE.ADMIT_DATE AS ADMIT_DATE,
    STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE.ICD10_ALL_CODE AS ICD10_ALL_CODE,
    STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE.ICD10_ALL_CLASS AS ICD10_ALL_CLASS,
    STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE.ICD10_ALL_DIAG_POA AS ICD10_ALL_DIAGNOSIS_POA,
    STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE.ICD10_ALL_POS AS ICD10_ALL_POS,
    STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE.FACILITY_ID AS FACILITY_ID,
    STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE.PATIENT_ID AS PATIENT_ID,
    STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE.DISCHARGE_DATE AS DISCHARGE_DATE,
    STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE.I_O_FLAG AS IN_OUT_FLAG,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref('helix_stg_daily_epic_stg_ahrq_patient_icd10_diagnosis_code') }} STG_AHRQ_PATIENT_ICD10_DIAGNOSIS_CODE

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	
