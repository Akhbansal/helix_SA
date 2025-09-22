--Model to load incremental data to FACT_ENCOUNTER_CPT4
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='FACT_ENCOUNTER_CPT4',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        [source('helix_analytics_de_proj_stg', 'STG_CLINICAL_AMBSURG_CPT4'),
        source('helix_analytics_de_proj_stg', 'STG_CLINICAL_OPVISITS_CPT4'),
        source('helix_analytics_de_proj_stg', 'STG_CLINICAL_ERVISITS_CPT4'),
        source('helix_analytics_de_proj_stg', 'STG_CLINICAL_INPATIENT_CPT4')],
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
    select ENCOUNTER_TYPE ,
	CPT4_POS ,
    CPT4_ID as CPT4_ID_SK ,
    CPT4_CODE ,
    PROCEDURE_DATE ,
    PROVIDER_ID ,
    SOURCE_DATE ,
    NATIVE_AMBSURG_ID ,
    NULL AS NATIVE_ER_VISIT_ID ,
    NULL AS NATIVE_OP_VISIT_ID ,
    NULL AS NATIVE_INPATIENT_ID ,
    CHARGE_LINE_BILLING_SYSTEM_ID ,
    NATIVE_TRANSACTION_ID ,
    NATIVE_CPT4_ID ,
    NATIVE_PROVIDER_ID ,
    NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
    NATIVE_ACCT_NUM_ID as NATIVE_ACCOUNT_NUMBER_ID ,
	null as CHARGE_AMOUNT,
	null as RELATIVE_VALUE_UNIT,
	null as WORK_RELATIVE_VALUE_UNIT,
	null as units,
    AMBSURG_CPT4_ID AS ENCOUNTER_CPT4_ID ,
    AMBSURG_ID AS ENCOUNTER_ID ,
	DATA_SOURCE_NAME ,
    'INCREMENTAL' as OPERATION_TYPE,
     current_timestamp as OPERATION_TIMESTAMP, 
	LAST_MODIFIED_DATE 

     from {{ ref("helix_stg_daily_epic_stg_clarity_ambsurg_cpt4") }}

     union

     select  ENCOUNTER_TYPE ,
	CPT4_POS ,
    CPT4_ID as CPT4_ID_SK ,
    CPT4_CODE ,
    PROCEDURE_DATE ,
    PROVIDER_ID ,
    SOURCE_DATE ,
    null as NATIVE_AMBSURG_ID ,
    NATIVE_ER_VISIT_ID ,
    NULL AS NATIVE_OP_VISIT_ID ,
    NULL AS NATIVE_INPATIENT_ID ,
    CHARGE_LINE_BILLING_SYSTEM_ID ,
    NATIVE_TRANSACTION_ID ,
    NATIVE_CPT4_ID ,
    NATIVE_PROVIDER_ID ,
    NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
    NATIVE_ACCT_NUM_ID as NATIVE_ACCOUNT_NUMBER_ID ,
	null as CHARGE_AMOUNT,
	null as RELATIVE_VALUE_UNIT,
	null as WORK_RELATIVE_VALUE_UNIT,
	null as units,
    ER_VISIT_CPT4_ID AS ENCOUNTER_CPT4_ID ,
    ER_VISIT_ID AS ENCOUNTER_ID ,
	DATA_SOURCE_NAME ,
    'INCREMENTAL' as OPERATION_TYPE,
     current_timestamp as OPERATION_TIMESTAMP, 
	LAST_MODIFIED_DATE  

     from {{ ref("helix_stg_daily_epic_stg_clarity_ervisits_cpt4") }}

    union

    select  ENCOUNTER_TYPE ,
	CPT4_POS ,
    CPT4_ID as CPT4_ID_SK ,
    CPT4_CODE ,
    PROCEDURE_DATE ,
    PROVIDER_ID ,
    SOURCE_DATE ,
    null as NATIVE_AMBSURG_ID ,
    null as NATIVE_ER_VISIT_ID ,
    NATIVE_OP_VISIT_ID ,
    NULL AS NATIVE_INPATIENT_ID ,
    CHARGE_LINE_BILLING_SYSTEM_ID ,
    NATIVE_TRANSACTION_ID ,
    NATIVE_CPT4_ID ,
    NATIVE_PROVIDER_ID ,
    NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
    NATIVE_ACCT_NUM_ID as NATIVE_ACCOUNT_NUMBER_ID ,
	CHARGE_AMOUNT as CHARGE_AMOUNT,-- to be added in stg table
	RELATIVE_VALUE_UNIT as RELATIVE_VALUE_UNIT,-- to be added in stg table
	WORK_RELATIVE_VALUE_UNIT as WORK_RELATIVE_VALUE_UNIT,-- to be added in stg table
	0 as units, -- to be added in stg table
    OP_VISIT_CPT4_ID AS ENCOUNTER_CPT4_ID ,
    OP_VISIT_ID AS ENCOUNTER_ID ,
	DATA_SOURCE_NAME ,
    'INCREMENTAL' as OPERATION_TYPE,
     current_timestamp as OPERATION_TIMESTAMP, 
	LAST_MODIFIED_DATE 

     from {{ ref("helix_stg_daily_epic_stg_clarity_opvisits_cpt4") }}


     union

    select     ENCOUNTER_TYPE ,
    CPT4_POS ,
    CPT4_ID as CPT4_ID_SK ,
    CPT4_CODE ,
    PROCEDURE_DATE ,
    PROVIDER_ID ,
    SOURCE_DATE ,
    NULL AS NATIVE_AMBSURG_ID ,
    NULL AS NATIVE_ER_VISIT_ID ,
    NULL AS NATIVE_OP_VISIT_ID ,
    NATIVE_INPATIENT_ID ,
    CHARGE_LINE_BILLING_SYSTEM_ID ,
    NATIVE_TRANSACTION_ID ,
    NATIVE_CPT4_ID ,
    NATIVE_PROVIDER_ID ,
    NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
    NATIVE_ACCT_NUM_ID as NATIVE_ACCOUNT_NUMBER_ID,
    CHARGE_AMOUNT as CHARGE_AMOUNT,-- to be added in stg table
	RELATIVE_VALUE_UNIT as RELATIVE_VALUE_UNIT,-- to be added in stg table
	WORK_RELATIVE_VALUE_UNIT as WORK_RELATIVE_VALUE_UNIT,-- to be added in stg table
	0 as units, -- to be added in stg table
    INPATIENT_CPT4_ID AS ENCOUNTER_CPT4_ID ,
    INPATIENT_ID AS ENCOUNTER_ID ,
	DATA_SOURCE_NAME ,
    'INCREMENTAL' as OPERATION_TYPE,
     current_timestamp as OPERATION_TIMESTAMP, 
	LAST_MODIFIED_DATE 
     
     from {{ ref("helix_stg_daily_epic_stg_clarity_inpatient_cpt4") }}


)

select *,
        {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
         from union_query

	 
{% if is_incremental() %}
  WHERE coalesce(union_query.LAST_MODIFIED_DATE, to_timestamp('1900-01-01'))
      > (
        select coalesce(max(LAST_MODIFIED_DATE), to_timestamp('1900-01-01'))
        from {{ this }}
      )
{% endif %}
       