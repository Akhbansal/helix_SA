
--Model to load incremental data from STG_AHRQ_CLINICAL_FOCUS_GROUP

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_AHRQ_CLINICAL_FOCUS_GROUP',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
		"{{update_pre_data_load_task_run_stats(
			source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_PATIENT_CLINICAL_FOCUS_GROUP'),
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
    RAW_PATIENT_CLINICAL_FOCUS_GROUP.FACILITY_ID AS FACILITY_ID,
    RAW_PATIENT_CLINICAL_FOCUS_GROUP.PATIENT_ID AS PATIENT_ID,
    TO_DATE(RAW_PATIENT_CLINICAL_FOCUS_GROUP.DISCHARGE_DATE) AS DISCHARGE_DATE,
    RAW_PATIENT_CLINICAL_FOCUS_GROUP.I_O_FLAG AS I_O_FLAG,
    TO_DATE(RAW_PATIENT_CLINICAL_FOCUS_GROUP.ADMIT_DATE) AS ADMIT_DATE,
    RAW_PATIENT_CLINICAL_FOCUS_GROUP.MEDICAL_RECORD AS MEDICAL_RECORD,
    RAW_PATIENT_CLINICAL_FOCUS_GROUP.CFG_SUBCLASS_CODE AS CFG_SUBCLASS_KEY,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_PATIENT_CLINICAL_FOCUS_GROUP") }} RAW_PATIENT_CLINICAL_FOCUS_GROUP

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	
