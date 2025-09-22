
--Model to load incremental data from FACT_AHRQ_PATIENT_ICD10_PROCEDURE_CODE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_AHRQ_PATIENT_ICD10_PROCEDURE_CODE',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
		"{{update_pre_data_load_task_run_stats(
			source('helix_analytics_de_proj_stg', 'STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE'),
			this,
			var('batch_name'),
			model.original_file_path,
			''
		)}}",
         " DELETE from {{this}} 
        where 
        discharge_date >= (select MIN(DISCHARGE_DATE) AS MIN_DISCH_DT_DEL
        FROM  {{ source('helix_analytics_de_proj_stg', 'STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE') }}  )
        AND
        discharge_date <= (select LAST_DAY(MAX(DISCHARGE_DATE)) AS MAX_DISCH_DT_DEL 
        FROM  {{ source('helix_analytics_de_proj_stg', 'STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE') }}  ) ","{{ set_query_tagging() }}"],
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
            WHEN MAX(ICD10_PROCEDURE_CODE_ASSIGNMENT_ID_SK) IS NULL THEN 1 
            ELSE MAX(ICD10_PROCEDURE_CODE_ASSIGNMENT_ID_SK) + 1 
            END AS ICD10_PROCEDURE_CODE_ASSIGNMENT_ID_SK FROM {{this}}) AS ICD10_PROCEDURE_CODE_ASSIGNMENT_ID_SK,
    STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE.FACILITY_ID AS FACILITY_ID,
    STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE.PATIENT_ID AS PATIENT_ID,
    STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE.DISCHARGE_DATE AS DISCHARGE_DATE,
    STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE.I_O_FLAG AS IN_OUT_FLAG,
    STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE.MEDICAL_RECORD AS MRN,
    STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE.ADMIT_DATE AS ADMIT_DATE,
    STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE.ICD10_ALL_CODE AS ICD10_ALL_CODE,
    STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE.ICD10_ALL_CLASS AS ICD10_ALL_CLASS,
    STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE.ICD10_ALL_POS AS ICD10_ALL_POS,
    STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE.ICD_PROC_DAY_NUM AS ICD_PROCEDURE_DAY_NUMBER,
    STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE.FACILITY_PROC_PRAC_CODE AS FACILITY_PROCEDURE_PRACTICE_CODE,
    STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE.ICD_PROC_DATE AS ICD_PROCEDURE_DATE,
    'PREMIER' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref('helix_stg_daily_epic_stg_ahrq_patient_icd10_procedure_code') }} STG_AHRQ_PATIENT_ICD10_PROCEDURE_CODE

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	

