--Model to load incremental data to STG_CLINICAL_OPVISIT_CPT4
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_OPVISITS_CPT4',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        [source('helix_analytics_de_proj_stg', 'STG_CLINICAL_OPVISITS_CPT4_HB'),
        source('helix_analytics_de_proj_stg', 'STG_CLINICAL_OPVISITS_CPT4_PB'),
		source('helix_analytics_de_proj_stg', 'STG_CLINICAL_OPVISITS_CPT4_TDL')],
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
     OP_VISIT_CPT4_ID,
	 OP_VISIT_ID,
	 NATIVE_OP_VISIT_ID,
	 CPT4_POS,
	 CPT4_ID,
	 NATIVE_CPT4_ID,
	 CPT4_CODE,
	 PROCEDURE_DATE,
	 PROVIDER_ID,
	 NATIVE_PROVIDER_ID,
	 SOURCE_DATE,
	 NATIVE_ACCT_NUM_ID,
     UPDATE_KEY ,
	 ETL_DELETE_FLG,
	 ETL_DELETE_DTTM,
	 CHARGE_LINE_BILLING_SYSTEM_ID,
	 NATIVE_CHG_LINE_BILL_SYSTEM_ID,
	 NATIVE_TRANSACTION_ID,
	 DATA_SOURCE_NAME,
     RELATIVE_VALUE_UNIT,
     WORK_RELATIVE_VALUE_UNIT,
     CHARGE_AMOUNT,
     UNITS,
     LAST_MODIFIED_DATE

     from {{ ref("helix_stg_daily_epic_stg_clarity_opvisit_cpt4_hb") }}

    union

     select ENCOUNTER_TYPE ,
     OP_VISIT_CPT4_ID,
	 OP_VISIT_ID,
	 NATIVE_OP_VISIT_ID,
	 CPT4_POS,
	 CPT4_ID,
	 NATIVE_CPT4_ID,
	 CPT4_CODE,
	 PROCEDURE_DATE,
	 PROVIDER_ID,
	 NATIVE_PROVIDER_ID,
	 SOURCE_DATE,
	 NATIVE_ACCT_NUM_ID,
     UPDATE_KEY ,
	 ETL_DELETE_FLG,
	 ETL_DELETE_DTTM,
	 CHARGE_LINE_BILLING_SYSTEM_ID,
	 NATIVE_CHG_LINE_BILL_SYSTEM_ID,
	 NATIVE_TRANSACTION_ID,
	 DATA_SOURCE_NAME,
     RELATIVE_VALUE_UNIT,
     WORK_RELATIVE_VALUE_UNIT,
     CHARGE_AMOUNT,
     UNITS,
     LAST_MODIFIED_DATE
     from {{ ref("helix_stg_daily_epic_stg_clarity_opvisit_cpt4_pb") }}
	 
	union

     select ENCOUNTER_TYPE ,
     OP_VISIT_CPT4_ID,
	 OP_VISIT_ID,
	 NATIVE_OP_VISIT_ID,
	 CPT4_POS,
	 CPT4_ID,
	 NATIVE_CPT4_ID,
	 CPT4_CODE,
	 PROCEDURE_DATE,
	 PROVIDER_ID,
	 NATIVE_PROVIDER_ID,
	 SOURCE_DATE,
	 NATIVE_ACCT_NUM_ID,
     UPDATE_KEY ,
	 ETL_DELETE_FLG,
	 ETL_DELETE_DTTM,
	 CHARGE_LINE_BILLING_SYSTEM_ID,
	 NATIVE_CHG_LINE_BILL_SYSTEM_ID,
	 NATIVE_TRANSACTION_ID,
	 DATA_SOURCE_NAME,
     RELATIVE_VALUE_UNIT,
     WORK_RELATIVE_VALUE_UNIT,
     CHARGE_AMOUNT,
     UNITS,
     LAST_MODIFIED_DATE
     from {{ ref("helix_stg_daily_epic_stg_clarity_opvisit_cpt4_tdl") }}
)

select *,
        {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
         from union_query
	 
{% if is_incremental() %}
    WHERE union_query.LAST_MODIFIED_DATE > (select 
            COALESCE(max(STG_CLINICAL_OPVISITS_CPT4.LAST_MODIFIED_DATE), '1900-01-01') 
            from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	         