
--Model to load incremental data from STG_AHRQ_PATIENT_CHARGES

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_AHRQ_PATIENT_CHARGES',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
		"{{update_pre_data_load_task_run_stats(
			source('helix_analytics_de_premier_proj_raw', 'RAW_HOSPITAL_ACQUIRED_CONDITIONS'),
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
    TO_DATE(RAW_HOSPITAL_ACQUIRED_CONDITIONS.ADMIT_DATE,'YYYY-MM-DD') AS ADMIT_DATE,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.CSA_HAC_KEY AS CSA_HAC_KEY,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.PAT_COUNT_HAI_POST_ADM AS PAT_COUNT_HAI_POST_ADM,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.TOTAL_CHARGES_HAI_POST_ADM AS TOTAL_CHARGES_HAI_POST_ADM,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.TOTAL_COST_HAI_POST_ADM AS TOTAL_COST_HAI_POST_ADM,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.PAT_COUNT_HAI_PRE_ADM AS PAT_COUNT_HAI_PRE_ADM,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.TOTAL_CHARGES_HAI_PRE_ADM AS TOTAL_CHARGES_HAI_PRE_ADM,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.TOTAL_COST_HAI_PRE_ADM  AS TOTAL_COST_HAI_PRE_ADM,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.HAC_MEDICARE_EST_CHARGES AS HAC_MEDICARE_EST_CHARGES,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.INDEX_COMP_IND AS INDEX_COMP_IND,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.READMIT_COMP_IND AS READMIT_COMP_IND,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.FACILITY_ID AS FACILITY_ID,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.PATIENT_ENC_ID AS PATIENT_ENC_ID,
    TO_DATE(RAW_HOSPITAL_ACQUIRED_CONDITIONS.DISCHARGE_DATE,'YYYY-MM-DD') AS DISCHARGE_DATE,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.I_O_FLAG AS I_O_FLAG,
    RAW_HOSPITAL_ACQUIRED_CONDITIONS.MEDICAL_RECORD AS MEDICAL_RECORD,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_HOSPITAL_ACQUIRED_CONDITIONS") }} RAW_HOSPITAL_ACQUIRED_CONDITIONS

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	
