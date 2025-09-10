-- TRunc & Reload
--Model to load incremental data from STG_AHRQ_PATIENT_SAFETY_INDICATORS90

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PREM_PT_ICD_PRCDRE_CDE_ASGMTS',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_PT_ICD_PRCDRE_CDE_ASGMTS'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","truncate table  IF EXISTS {{this}} ","{{ set_query_tagging() }}"],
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
ICD_PRCDRE_CDE_ASGMTS.ADMIT_DATE              	AS	 ADMIT_DATE              	,
ICD_PRCDRE_CDE_ASGMTS.DISCHARGE_DATE         	AS	 DISCHARGE_DATE         	,
ICD_PRCDRE_CDE_ASGMTS.FACILITY_PROC_PRAC_CODE 	AS	 FACILITY_PROC_PRAC_CODE 	,
ICD_PRCDRE_CDE_ASGMTS.I_O_FLAG                	AS	 I_O_FLAG                	,
ICD_PRCDRE_CDE_ASGMTS.ICD_CLASS               	AS	 ICD_CLASS               	,
ICD_PRCDRE_CDE_ASGMTS.ICD_CODE                	AS	 ICD_CODE                	,
ICD_PRCDRE_CDE_ASGMTS.ICD_POS                	AS	 ICD_POS                	,
ICD_PRCDRE_CDE_ASGMTS.ICD_PROC_DATE           	AS	 ICD_PROC_DATE           	,
ICD_PRCDRE_CDE_ASGMTS.ICD_PROC_DAY_NUM        	AS	 ICD_PROC_DAY_NUM        	,
ICD_PRCDRE_CDE_ASGMTS.ICD9_DERIVED_IND        	AS	 ICD9_DERIVED_IND        	,
ICD_PRCDRE_CDE_ASGMTS.MEDICAL_RECORD          	AS	 MEDICAL_RECORD          	,
ICD_PRCDRE_CDE_ASGMTS.PATIENT_ID             	AS	 PATIENT_ID             	,
ICD_PRCDRE_CDE_ASGMTS.FACILITY_ID            	AS	FACILITY_ID            	,

--{{ dbt_utils.generate_surrogate_key(['PROVIDER_NAME','BEDS','COST_TYPE','PROVIDER_ADDRESS','PROVIDER_CITY','PROVIDER_STATE','PROVIDER_MAIL_ZIP','RESIDENCY_PRG','URBAN_RURAL','AHA_NUMBER','COST_TYPE_DESC','PROVIDER_STATE_NAME','PROVIDER_AREA','PROVIDER_AREA_DESC','PROVIDER_REGION','PROVIDER_REGION_DESC','TEACHING','CMI','TOTAL_BEDS','ACUTE_BEDS','SUB_ACUTE_BEDS','PSYCH_BEDS','PCT_MEDICARE','PCT_MANAGED_CARE','PROVIDER_CITY_FIRST_LETTER','BURN_CENTER','HR_NEONATAL_CARE','MAJ_CARDIAC_SURGERY','MAJ_ORGAN_TRANSPLANT','HIGH_MANAGED_CARE','HIGH_MEDICARE','OUTPATIENT_CARE']) }}
 --                           AS CHECKSUM_HASH_KEY,
    'PREMIER' AS DATA_SOURCE_NAME,
    ICD_PRCDRE_CDE_ASGMTS.MODIFIED_DATE AS MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_PT_ICD_PRCDRE_CDE_ASGMTS") }} ICD_PRCDRE_CDE_ASGMTS
    

{% if is_incremental() %}
    -- WHERE AHRQ_PATIENT_SAFETY_INDICATOR90.LAST_MODIFIED_DATE > (select COALESCE(max(AHRQ_PATIENT_SAFETY_INDICATORS90.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        