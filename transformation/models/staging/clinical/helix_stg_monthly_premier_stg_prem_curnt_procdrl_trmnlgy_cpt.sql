-- TRunc & Reload
--Model to load incremental data from 

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PREM_CURNT_PROCDRL_TRMNLGY_CPT',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_CURRENT_PROCEDURAL_TERMINOLOGY_CPT'),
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
    cpt.PROVIDER_NUMBER	AS	PROVIDER_NUMBER	,
    cpt.PATIENT_ID	AS	PATIENT_ID	,
    cpt.DISCHARGE_DATE	AS	DISCHARGE_DATE	,
    cpt.I_O_FLAG	AS	I_O_FLAG	,
    cpt.MEDICAL_RECORD	AS	MEDICAL_RECORD	,
    cpt.ADMIT_DATE	AS	ADMIT_DATE	,
    cpt.CPT_CODE	AS	CPT4_CODE	,
    cpt.CPT_POS	AS	CPT4_POS	,
 'PREMIER' AS DATA_SOURCE_NAME,
    sysdate() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_CURRENT_PROCEDURAL_TERMINOLOGY_CPT") }} cpt

{% if is_incremental() %}
     WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
