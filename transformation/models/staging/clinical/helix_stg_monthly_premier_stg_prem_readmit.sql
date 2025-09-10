-- TRunc & Reload
--Model to load incremental data from 

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PREM_READMIT',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_READMIT'),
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
    prem_readmit.FACILITY_ID	AS	FACILITY_ID	,
    prem_readmit.MEDICAL_RECORD	AS	MEDICAL_RECORD	,
    prem_readmit.INIT_ADMIT_DATE	AS	INIT_ADMIT_DATE	,
    prem_readmit.INIT_DISCHARGE_DATE	AS	INIT_DISCHARGE_DATE	,
    prem_readmit.INIT_I_O_FLAG	AS	INIT_I_O_FLAG	,
    prem_readmit.INIT_PATIENT_ID	AS	INIT_PATIENT_ID	,
    prem_readmit.READMIT_PATIENT_ID	AS	READMIT_PATIENT_ID	,
    prem_readmit.READMIT_DISCHARGE_DATE	AS	READMIT_DISCHARGE_DATE	,
    prem_readmit.READMIT_I_O_FLAG	AS	READMIT_I_O_FLAG	,
    prem_readmit.READMIT_ADMIT_DATE	AS	READMIT_ADMIT_DATE	,
    prem_readmit.DAYS_BETWEEN_VISITS	AS	DAYS_BETWEEN_VISITS	,

   -- {{ dbt_utils.generate_surrogate_key(['PROVIDER_PHY_NAME','PRAC_SPECIALTY_CODE','PRAC_SPECIALTY_DESC']) }} AS CHECKSUM_HASH_KEY,

    'PREMIER' AS DATA_SOURCE_NAME,
    prem_readmit.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_READMIT") }} prem_readmit

{% if is_incremental() %}
    -- WHERE AHRQ_PATIENT_SAFETY_INDICATOR90.LAST_MODIFIED_DATE > (select COALESCE(max(AHRQ_PATIENT_SAFETY_INDICATORS90.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
