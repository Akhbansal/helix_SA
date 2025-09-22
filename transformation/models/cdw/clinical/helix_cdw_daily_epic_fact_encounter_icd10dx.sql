--Model to load incremental data to FACT_ENCOUNTER_ICD10DX
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='FACT_ENCOUNTER_ICD10DX',
    unique_key=['ENCOUNTER_TYPE','ENCOUNTER_ID','ICD10DX_POS','ICD10DX_LINE','ICD10DX_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        [source('helix_analytics_de_proj_stg', 'STG_CLINICAL_AMBSURG_ICD10DX'),
        source('helix_analytics_de_proj_stg', 'STG_CLINICAL_OPVISITS_ICD10DX'),
        source('helix_analytics_de_proj_stg', 'STG_CLINICAL_ERVISITS_ICD10DX'),
        source('helix_analytics_de_proj_stg', 'STG_CLINICAL_INPATIENTS_ICD10DX')],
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
   select      ENCOUNTER_TYPE ,
	ILLNESS_SEVERITY_ID as SEVERITY_OF_ILLNESS_ID,
    NATIVE_ILLNESS_SEVERITY_ID as NATIVE_SEVERITY_OF_ILLNESS_ID ,
    MORTALITY_RISK_ID as RISK_OF_MORTALITY_ID_SK,
    NATIVE_ACCT_NUM_ID as NATIVE_ACCOUNT_NUMBER_ID,
	null as ACCOUNT_NUMBER_ID,
    CHARGE_LINE_BILLING_SYSTEM_ID as CHARGE_LINE_BILLING_SYSTEM_ID_SK,
    NATIVE_MORTALITY_RISK_ID as NATIVE_RISK_OF_MORTALITY_ID ,
    NATIVE_AMBSURG_ID ,
	null as NATIVE_INPATIENT_ID ,
	null as NATIVE_ER_VISIT_ID ,
	null as NATIVE_OP_VISIT_ID ,
    NATIVE_ICD10DX_ID ,
    NATIVE_DIAGNOSIS_TYPE_ID ,
    null as NATIVE_PRESENT_ON_ADMISSION_ID ,
	null as PRESENT_ON_ADMISSION_ID,
    null as NATIVE_PROVIDER_NUMBER ,
    NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
    NATIVE_TRANSACTION_ID , 
    ICD10DX_POS ,
    ICD10DX_CODE ,
    ICD10DX_ID as ICD10DX_ID_SK ,
	null as ICD10DX_LINE,
    DIAGNOSIS_TYPE_ID as DIAGNOSIS_TYPE_ID_SK ,
    BPOA as BPOA_FLAG ,
	SOURCE_DATE,
	null as NATIVE_TRANSACTION_DIAGNOSIS_ID,
	null as DATE_SEEN,
	null as CONVERTED_FROM_INPATIENT_S,
	AMBSURG_ICD10DX_ID as ENCOUNTER_ICD10_DX_ID ,
    AMBSURG_ID as ENCOUNTER_ID ,
    DIAGNOSIS_SOURCE,
	DATA_SOURCE_NAME ,
	LAST_MODIFIED_DATE  

     from {{ ref("helix_stg_daily_epic_stg_clarity_ambsurg_icd10dx") }}

     union

     select 
	     ENCOUNTER_TYPE ,
	 null as SEVERITY_OF_ILLNESS_ID,
    null as NATIVE_SEVERITY_OF_ILLNESS_ID ,
    null as RISK_OF_MORTALITY_ID_SK,
    NATIVE_ACCT_NUM_ID as NATIVE_ACCOUNT_NUMBER_ID,
	null as ACCOUNT_NUMBER_ID,
    CHARGE_LINE_BILLING_SYSTEM_ID as CHARGE_LINE_BILLING_SYSTEM_ID_SK,
    null as NATIVE_RISK_OF_MORTALITY_ID ,
    null as NATIVE_AMBSURG_ID ,
	null as NATIVE_INPATIENT_ID ,
	NATIVE_ER_VISIT_ID ,
	null as NATIVE_OP_VISIT_ID ,
    NATIVE_ICD10DX_ID ,
    NATIVE_DIAGNOSIS_TYPE_ID ,
    null as NATIVE_PRESENT_ON_ADMISSION_ID ,
	null as PRESENT_ON_ADMISSION_ID,
    null as NATIVE_PROVIDER_NUMBER ,
    NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
    NATIVE_TRANSACTION_ID , 
    ICD10DX_POS ,
    ICD10DX_CODE ,
    ICD10DX_ID as ICD10DX_ID_SK ,
	null as ICD10DX_LINE,
    DIAGNOSIS_TYPE_ID as DIAGNOSIS_TYPE_ID_SK ,
    null as BPOA_FLAG ,
	SOURCE_DATE,
	null as NATIVE_TRANSACTION_DIAGNOSIS_ID,
	null as DATE_SEEN,
	CONVERTED_FROM_INPATIENTS as CONVERTED_FROM_INPATIENT_S,
	ER_VISIT_ICD10DX_ID as ENCOUNTER_ICD10_DX_ID ,
    ER_VISIT_ID as ENCOUNTER_ID ,
    DIAGNOSIS_SOURCE,
	DATA_SOURCE_NAME ,
	LAST_MODIFIED_DATE

     from {{ ref("helix_stg_daily_epic_stg_clarity_ervisits_icd10dx") }}

    union

   select 
	ENCOUNTER_TYPE ,
	null as SEVERITY_OF_ILLNESS_ID,
    null as NATIVE_SEVERITY_OF_ILLNESS_ID ,
    null as RISK_OF_MORTALITY_ID_SK,
    NATIVE_ACCT_NUM_ID as NATIVE_ACCOUNT_NUMBER_ID,
	ACCT_NUM_ID as ACCOUNT_NUMBER_ID,
    CHARGE_LINE_BILLING_SYSTEM_ID as CHARGE_LINE_BILLING_SYSTEM_ID_SK,
    null as NATIVE_RISK_OF_MORTALITY_ID ,
    null as NATIVE_AMBSURG_ID ,
	null as NATIVE_INPATIENT_ID ,
	null as NATIVE_ER_VISIT_ID ,
	NATIVE_OP_VISIT_ID ,
    NATIVE_ICD10DX_ID ,
    NATIVE_DIAGNOSIS_TYPE_ID ,
    null as NATIVE_PRESENT_ON_ADMISSION_ID ,
	null as PRESENT_ON_ADMISSION_ID,
    NATIVE_PROVIDER_ID as NATIVE_PROVIDER_NUMBER ,
    NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
    NATIVE_TRANSACTION_ID , 
    ICD10DX_POS ,
    ICD10DX_CODE ,
    ICD10DX_ID as ICD10DX_ID_SK ,
	ICD10DX_LINE as ICD10DX_LINE,
    DIAGNOSIS_TYPE_ID as DIAGNOSIS_TYPE_ID_SK ,
    null as BPOA_FLAG ,
	SOURCE_DATE,
	NATIVE_TRANS_DX_ID as NATIVE_TRANSACTION_DIAGNOSIS_ID,
	SEEN as DATE_SEEN,
	null as CONVERTED_FROM_INPATIENT_S,
	OP_VISIT_ICD10DX_ID as ENCOUNTER_ICD10_DX_ID ,
    OP_VISIT_ID as ENCOUNTER_ID ,
    DIAGNOSIS_SOURCE,   
	DATA_SOURCE_NAME ,
	LAST_MODIFIED_DATE

     from {{ ref("helix_stg_daily_epic_stg_clarity_opvisits_icd10dx") }}

     union

     select ENCOUNTER_TYPE ,
	ILLNESS_SEVERITY_ID as SEVERITY_OF_ILLNESS_ID,
    NATIVE_ILLNESS_SEVERITY_ID as NATIVE_SEVERITY_OF_ILLNESS_ID ,
    MORTALITY_RISK_ID as RISK_OF_MORTALITY_ID_SK,
    NATIVE_ACCT_NUM_ID as NATIVE_ACCOUNT_NUMBER_ID,
	null as ACCOUNT_NUMBER_ID,
    CHARGE_LINE_BILLING_SYSTEM_ID as CHARGE_LINE_BILLING_SYSTEM_ID_SK,
    NATIVE_MORTALITY_RISK_ID as NATIVE_RISK_OF_MORTALITY_ID ,
    null as NATIVE_AMBSURG_ID ,
	NATIVE_INPATIENT_ID ,
	null as NATIVE_ER_VISIT_ID ,
	null as NATIVE_OP_VISIT_ID ,
    NATIVE_ICD10DX_ID ,
    NATIVE_DIAGNOSIS_TYPE_ID ,
    NATIVE_PRESENT_ON_ADMISSION_ID as NATIVE_PRESENT_ON_ADMISSION_ID , -- missing from table
	PRESENT_ON_ADMISSION_ID,
    null as NATIVE_PROVIDER_NUMBER ,
    NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
    NATIVE_TRANSACTION_ID , 
    ICD10DX_POS ,
    ICD10DX_CODE ,
    ICD10DX_ID as ICD10DX_ID_SK ,
	null as ICD10DX_LINE,
    DIAGNOSIS_TYPE_ID as DIAGNOSIS_TYPE_ID_SK ,
    bpoa as BPOA_FLAG ,
	SOURCE_DATE,
	null as NATIVE_TRANSACTION_DIAGNOSIS_ID,
	null as DATE_SEEN,
	null as CONVERTED_FROM_INPATIENT_S,
	INPATIENTS_ICD10DX_ID as ENCOUNTER_ICD10_DX_ID ,
    INPATIENT_ID as ENCOUNTER_ID , 
    DIAGNOSIS_SOURCE,  
	DATA_SOURCE_NAME ,
	LAST_MODIFIED_DATE
     
     from {{ ref("helix_stg_daily_epic_stg_clarity_inpatients_icd10dx") }}

)

select *,
        {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
         from union_query

	 
{% if is_incremental() %}
    WHERE union_query.LAST_MODIFIED_DATE > (select 
            COALESCE(max(FACT_ENCOUNTER_ICD10DX.LAST_MODIFIED_DATE), '1900-01-01') 
            from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	         