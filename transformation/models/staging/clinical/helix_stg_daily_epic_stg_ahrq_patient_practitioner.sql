
--Model to load incremental data from STG_AHRQ_PATIENT_PRACTITIONER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_AHRQ_PATIENT_PRACTITIONER',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
		"{{update_pre_data_load_task_run_stats(
			source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_ALL_PRACTITIONER'),
			this,
			var('batch_name'),
			model.original_file_path,
			var('where_clause_source_col_name')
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
    RAW_ALL_PRACTITIONER.FACILITY_ID AS FACILITY_ID,
    RAW_ALL_PRACTITIONER.PATIENT_ID AS PATIENT_ID,
    CAST(RAW_ALL_PRACTITIONER.DISCHARGE_DATE AS VARCHAR) AS DISCHARGE_DATE,
    RAW_ALL_PRACTITIONER.I_O_FLAG AS I_O_FLAG,
    CAST(RAW_ALL_PRACTITIONER.ADMIT_DATE AS VARCHAR) AS ADMIT_DATE,
    RAW_ALL_PRACTITIONER.MEDICAL_RECORD AS MEDICAL_RECORD,
    RAW_ALL_PRACTITIONER.FACILITY_PRAC_CODE AS FACILITY_PRAC_CODE,
    RAW_ALL_PRACTITIONER.ROLE_KEY AS ROLE_KEY,
    RAW_ALL_PRACTITIONER.ROLE_DESC AS ROLE_DESC,
    RAW_ALL_PRACTITIONER.NATIONAL_PROVIDER_ID AS NATIONAL_PROVIDER_ID,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_ALL_PRACTITIONER") }} RAW_ALL_PRACTITIONER

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	
