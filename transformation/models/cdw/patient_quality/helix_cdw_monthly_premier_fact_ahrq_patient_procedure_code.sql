
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_AHRQ_PATIENT_PROCEDURE_CODE',
    unique_key=['DISCHARGE_DATE','FACILITY_ID','MRN','PATIENT_ID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_PT_ICD_PRCDRE_CDE_ASGMTS'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}",
      " DELETE from {{this}} 
        where 
        discharge_date >= (select MIN(DISCHARGE_DATE) AS MIN_DISCH_DT_DEL
        FROM  {{ ref('helix_stg_monthly_premier_stg_core_patient_element') }}  )
        AND
        discharge_date <= (select LAST_DAY(MAX(DISCHARGE_DATE)) AS MAX_DISCH_DT_DEL 
        FROM  {{ ref('helix_stg_monthly_premier_stg_core_patient_element') }}  ) ", "{{ set_query_tagging() }}"
        ],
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
PAT_PROC_CD.ADMIT_DATE              	AS	ADMIT_DATE, 
PAT_PROC_CD.DISCHARGE_DATE         	AS	DISCHARGE_DATE,
PAT_PROC_CD.FACILITY_PROC_PRAC_CODE 	AS	FACILITY_PROCEDURE_PRACTICE_CODE,
PAT_PROC_CD.I_O_FLAG                	AS	IN_OUT_FLAG,
PAT_PROC_CD.ICD_CLASS               	AS	ICD_CLASS,
PAT_PROC_CD.ICD_CODE                	AS	ICD_CODE,
PAT_PROC_CD.ICD_POS                	AS	ICD_POS,
PAT_PROC_CD.ICD_PROC_DATE           	AS	ICD_PROCEDURE_DATE,
PAT_PROC_CD.ICD_PROC_DAY_NUM        	AS	ICD_PROCEDURE_DAY_NUMBER,
PAT_PROC_CD.ICD9_DERIVED_IND        	AS	ICD9_DERIVED_INDICATOR,
PAT_PROC_CD.MEDICAL_RECORD          	AS	MRN,
PAT_PROC_CD.PATIENT_ID             	AS	PATIENT_ID,
PAT_PROC_CD.FACILITY_ID            	AS	FACILITY_ID,

 (SELECT CASE WHEN MAX(PATIENT_ICD_PROCEDURE_CODE_ASSIGNMENT_ID_SK) IS NULL THEN 1 ELSE MAX(PATIENT_ICD_PROCEDURE_CODE_ASSIGNMENT_ID_SK)+1 END AS PATIENT_ICD_PROCEDURE_CODE_ASSIGNMENT_ID_SK FROM {{this}}) AS PATIENT_ICD_PROCEDURE_CODE_ASSIGNMENT_ID_SK,

PAT_PROC_CD.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
PAT_PROC_CD.MODIFIED_DATE AS MODIFIED_DATE,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref('helix_stg_monthly_premier_stg_prem_pt_icd_prcdre_cde_asgmts') }} PAT_PROC_CD

{% if is_incremental() %}
    -- WHERE   STG_CORE_PATIENT_ELEMENT.MODIFIED_DATE > (select COALESCE(max(MODIFIED_DATE), '1900-01-01') from {{this}})  -- This may not be req , pl CHECK
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
    -- AND STG_FAC_DEMOG.CHECKSUM_HASH_KEY 
{% endif %}