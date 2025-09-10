-- TRunc & Reload
--Model to load incremental data from STG_PREM_RESOURCE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PREM_RESOURCE',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_RESOURCE'),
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
RAW_PREM_RES.ADMIT_DATE	AS	ADMIT_DATE	,
RAW_PREM_RES.CDM_CODE	AS	CDM_CODE	,
RAW_PREM_RES.DISCHARGE_DATE	AS	DISCHARGE_DATE	,
RAW_PREM_RES.FACILITY_ID	AS	FACILITY_ID	,
RAW_PREM_RES.I_O_FLAG	AS	I_O_FLAG	,
RAW_PREM_RES.MEDICAL_RECORD	AS	MEDICAL_RECORD	,
RAW_PREM_RES.PATIENT_ID	AS	PATIENT_ID	,
RAW_PREM_RES.QUANTITY	AS	QUANTITY	,
RAW_PREM_RES.RESOURCE_CHARGES	AS	RESOURCE_CHARGES	,
RAW_PREM_RES.RESOURCE_COST	AS	RESOURCE_COST	,
RAW_PREM_RES.RESOURCE_FIXED_COST 	AS	RESOURCE_FIXED_COST 	,
RAW_PREM_RES.RESOURCE_VAR_COST	AS	RESOURCE_VAR_COST	,
RAW_PREM_RES.SERV_DAY_NUMBER	AS	SERV_DAY_NUMBER	,
RAW_PREM_RES.SERVICE_DATE	AS	SERVICE_DATE	,
'PREMIER' AS DATA_SOURCE_NAME,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_RESOURCE") }} RAW_PREM_RES
    

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        