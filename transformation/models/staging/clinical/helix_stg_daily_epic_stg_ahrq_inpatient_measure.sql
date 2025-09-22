
--Model to load incremental data from STG_AHRQ_INPATIENT_MEASURE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_AHRQ_INPATIENT_MEASURE',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
		"{{update_pre_data_load_task_run_stats(
			source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_INPATIENT_QUALITY_MEASURES'),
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
    RAW_INPATIENT_QUALITY_MEASURES.FACILITY_ID AS FACILITY_ID,
    RAW_INPATIENT_QUALITY_MEASURES.PATIENT_ENC_ID AS PATIENT_ENC_ID,
    CAST(RAW_INPATIENT_QUALITY_MEASURES.DISCHARGE_DATE AS VARCHAR) AS DISCHARGE_DATE,
    RAW_INPATIENT_QUALITY_MEASURES.I_O_FLAG AS I_O_FLAG,
    CAST(RAW_INPATIENT_QUALITY_MEASURES.ADMIT_DATE AS VARCHAR) AS ADMIT_DATE,
    RAW_INPATIENT_QUALITY_MEASURES.MEDICAL_RECORD AS MEDICAL_RECORD,
    RAW_INPATIENT_QUALITY_MEASURES.QMR_MEASURE_CODE AS QMR_MEASURE_CODE,
    RAW_INPATIENT_QUALITY_MEASURES.PAT_MEASURE_DEN AS PAT_MEASURE_DEN,
    RAW_INPATIENT_QUALITY_MEASURES.PAT_MEASURE_NUM AS PAT_MEASURE_NUM,
    RAW_INPATIENT_QUALITY_MEASURES.PAT_MEASURE_REASON AS PAT_MEASURE_REASON,
    RAW_INPATIENT_QUALITY_MEASURES.PAT_MEASURE_VALUE AS PAT_MEASURE_VALUE,
    RAW_INPATIENT_QUALITY_MEASURES.PAT_MEASURE_MINS AS PAT_MEASURE_MINS,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_INPATIENT_QUALITY_MEASURES") }} RAW_INPATIENT_QUALITY_MEASURES

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	
