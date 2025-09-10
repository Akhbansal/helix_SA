
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_AHRQ_PATIENT_DIAGNOSIS_CODE',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PATIENT_ICD_DIAGNOSIS_CODE_ASSIGNMENT'),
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
        FROM  {{ ref('helix_stg_monthly_premier_stg_core_patient_element') }}  ) ","{{ set_query_tagging() }}"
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
STG_DIAG_CD_ASSN.admit_date	AS	ADMIT_DATE	,
STG_DIAG_CD_ASSN.discharge_date	AS	DISCHARGE_DATE	,
STG_DIAG_CD_ASSN.facility_id	AS	FACILITY_ID_SK	,
STG_DIAG_CD_ASSN.icd_class	AS	ICD_CLASS	,
STG_DIAG_CD_ASSN.icd_code	AS	ICD_CODE	,
STG_DIAG_CD_ASSN.icd_diag_poa	AS	ICD_DIAGNOSIS_POA	,
STG_DIAG_CD_ASSN.icd_pos	AS	ICD_POS	,
STG_DIAG_CD_ASSN.icd9_derived_ind	AS	ICD9_DERIVED_INDICATOR	,
STG_DIAG_CD_ASSN.i_o_flag	AS	IN_OUT_FLAG	,
STG_DIAG_CD_ASSN.medical_record	AS	MRN	,
STG_DIAG_CD_ASSN.patient_id	AS	PATIENT_ID_SK	,
(SELECT CASE WHEN MAX(PATIENT_ICD_DIAGNOSIS_CODE_ASSIGNMENTS_ID) IS NULL THEN 1 ELSE MAX(PATIENT_ICD_DIAGNOSIS_CODE_ASSIGNMENTS_ID)+1 END AS PATIENT_ICD_DIAGNOSIS_CODE_ASSIGNMENTS_ID FROM {{this}}) AS PATIENT_ICD_DIAGNOSIS_CODE_ASSIGNMENTS_ID,

STG_DIAG_CD_ASSN.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
STG_DIAG_CD_ASSN.MODIFIED_DATE AS MODIFIED_DATE,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref('helix_stg_monthly_premier_stg_patient_icd_diagnosis_code_assignment') }} STG_DIAG_CD_ASSN

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}