--Model to load incremental data to STG_CLINICAL_OPVISITS_ICD10DX
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_OPVISITS_ICD10DX',
    unique_key=['ICD10DX_POS','DIAGNOSIS_TYPE_ID','ICD10DX_CODE','NATIVE_OP_VISIT_ID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        [source('helix_analytics_de_proj_stg', 'STG_CLINICAL_OPVISITS_ICD10DX_HB'),
        source('helix_analytics_de_proj_stg', 'STG_CLINICAL_OPVISITS_ICD10DX_PB'),
		source('helix_analytics_de_proj_stg', 'STG_CLINICAL_OPVISITS_ICD10DX_ENC'),
		source('helix_analytics_de_proj_stg', 'STG_CLINICAL_OPVISITS_ICD10DX_DIAG')],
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

with union_query as (
    select 'OP_VISITS' as ENCOUNTER_TYPE ,
		OP_VISIT_ICD10DX_ID, 
		OP_VISIT_ID ,
		CAST(PATIENT_ID as VARCHAR) as PATIENT_ID,
		MRN ,
		SEEN ,
		ICD10DX_POS ,
		ICD10DX_LINE ,
		NATIVE_OP_VISIT_ID ,
		ICD10DX_CODE ,
		ICD10DX_ID ,
		NATIVE_ICD10DX_ID ,
		DIAGNOSIS_TYPE_ID ,
		NATIVE_DIAGNOSIS_TYPE_ID ,
		SOURCE_DATE ,
		SOURCE_SYSTEM ,
		UPDATE_KEY ,
		ACCT_NUM_ID ,
		NATIVE_ACCT_NUM_ID ,
		PROVIDER_ID ,
		NATIVE_PROVIDER_ID ,
		ETL_DELETE_FLG ,
		ETL_DELETE_DTTM ,
		CHARGE_LINE_BILLING_SYSTEM_ID ,
		NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
		NATIVE_TRANSACTION_ID ,
		NATIVE_TRANS_DX_ID ,
		DATA_SOURCE_NAME ,
		LAST_MODIFIED_DATE,
        '' as DIAGNOSIS_SOURCE

     from {{ ref('helix_stg_daily_epic_stg_clarity_opvisits_icd10dx_diag') }}

     union

     select 'OP_VISITS' as ENCOUNTER_TYPE ,
		OP_VISIT_ICD10DX_ID, 
		OP_VISIT_ID ,
		CAST(PATIENT_ID as VARCHAR) as PATIENT_ID,
		MRN ,
		SEEN ,
		ICD10DX_POS ,
		ICD10DX_LINE ,
		NATIVE_OP_VISIT_ID ,
		ICD10DX_CODE ,
		ICD10DX_ID ,
		NATIVE_ICD10DX_ID ,
		DIAGNOSIS_TYPE_ID ,
		NATIVE_DIAGNOSIS_TYPE_ID ,
		SOURCE_DATE ,
		SOURCE_SYSTEM ,
		UPDATE_KEY ,
		ACCT_NUM_ID ,
		NATIVE_ACCT_NUM_ID ,
		PROVIDER_ID ,
		NATIVE_PROVIDER_ID ,
		ETL_DELETE_FLG ,
		ETL_DELETE_DTTM ,
		CHARGE_LINE_BILLING_SYSTEM_ID ,
		NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
		NATIVE_TRANSACTION_ID ,
		NATIVE_TRANS_DX_ID ,
		DATA_SOURCE_NAME ,
		LAST_MODIFIED_DATE,
        'BILLING_HB' as DIAGNOSIS_SOURCE

     from {{ ref("helix_stg_daily_epic_stg_clarity_opvisits_icd10dx_hb") }}
	 
	 union
	 
	 select 'OP_VISITS' as ENCOUNTER_TYPE ,
		OP_VISIT_ICD10DX_ID, 
		OP_VISIT_ID ,
		CAST(PATIENT_ID as VARCHAR) as PATIENT_ID,
		MRN ,
		SEEN ,
		ICD10DX_POS ,
		ICD10DX_LINE ,
		NATIVE_OP_VISIT_ID ,
		ICD10DX_CODE ,
		ICD10DX_ID ,
		NATIVE_ICD10DX_ID ,
		DIAGNOSIS_TYPE_ID ,
		NATIVE_DIAGNOSIS_TYPE_ID ,
		SOURCE_DATE ,
		SOURCE_SYSTEM ,
		UPDATE_KEY ,
		ACCT_NUM_ID ,
		NATIVE_ACCT_NUM_ID ,
		PROVIDER_ID ,
		NATIVE_PROVIDER_ID ,
		ETL_DELETE_FLG ,
		ETL_DELETE_DTTM ,
		CHARGE_LINE_BILLING_SYSTEM_ID ,
		NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
		NATIVE_TRANSACTION_ID ,
		NATIVE_TRANS_DX_ID ,
		DATA_SOURCE_NAME ,
		LAST_MODIFIED_DATE,
        'BILLING_PB' as DIAGNOSIS_SOURCE

     from {{ ref("helix_stg_daily_epic_stg_clarity_opvisits_icd10dx_pb") }}
	 
	 union
	 
	 select 'OP_VISITS' as ENCOUNTER_TYPE ,
		OP_VISIT_ICD10DX_ID, 
		OP_VISIT_ID ,
		CAST( PATIENT_ID as VARCHAR) as PATIENT_ID,
		MRN ,
		SEEN ,
		ICD10DX_POS ,
		ICD10DX_LINE ,
		NATIVE_OP_VISIT_ID ,
		ICD10DX_CODE ,
		ICD10DX_ID ,
		NATIVE_ICD10DX_ID ,
		DIAGNOSIS_TYPE_ID ,
		NATIVE_DIAGNOSIS_TYPE_ID ,
		SOURCE_DATE ,
		SOURCE_SYSTEM ,
		UPDATE_KEY ,
		ACCT_NUM_ID ,
		NATIVE_ACCT_NUM_ID ,
		PROVIDER_ID ,
		NATIVE_PROVIDER_ID ,
		ETL_DELETE_FLG ,
		ETL_DELETE_DTTM ,
		CHARGE_LINE_BILLING_SYSTEM_ID ,
		NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
		NATIVE_TRANSACTION_ID ,
		NATIVE_TRANS_DX_ID ,
		DATA_SOURCE_NAME ,
		LAST_MODIFIED_DATE,
        '' as DIAGNOSIS_SOURCE

     from {{ ref("helix_stg_daily_epic_stg_clarity_opvisits_icd10dx_enc") }}
	 
	 

)

select *,
        {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
         from union_query

	 
{% if is_incremental() %}
    WHERE union_query.LAST_MODIFIED_DATE > (select 
            COALESCE(max(STG_CLINICAL_OPVISITS_ICD10DX.LAST_MODIFIED_DATE), '1900-01-01') 
            from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	         