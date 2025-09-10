-- TRunc & Reload
--Model to load incremental data from 

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PREM_MS_DRG_REFERENCE',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_MS_DRG_REFERENCE'),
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
drg_ref.MS_DRG 	AS	MS_DRG	,
drg_ref.MS_DRG_DESC	AS	MS_DRG_DESC	,
drg_ref.MS_DRG_MDC	AS	MS_DRG_MDC	,
drg_ref.MDC_DESC	AS	MDC_DESC	,
drg_ref.MS_DRG_BUSINESS_LINE	AS	MS_DRG_BUSINESS_LINE	,
drg_ref.MS_DRG_BUSINESS_LINE_DESC	AS	MS_DRG_BUSINESS_LINE_DESC	,
drg_ref.MS_DRG_DTL_BUSINESS_LINE	AS	MS_DRG_DTL_BUSINESS_LINE	,
drg_ref.MS_DRG_DTL_BUSINESS_LINE_DESC	AS	MS_DRG_DTL_BUSINESS_LINE_DESC	,

   -- {{ dbt_utils.generate_surrogate_key(['PROVIDER_PHY_NAME','PRAC_SPECIALTY_CODE','PRAC_SPECIALTY_DESC']) }} AS CHECKSUM_HASH_KEY,

    'PREMIER' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_MS_DRG_REFERENCE") }} drg_ref

{% if is_incremental() %}
    -- WHERE AHRQ_PATIENT_SAFETY_INDICATOR90.LAST_MODIFIED_DATE > (select COALESCE(max(AHRQ_PATIENT_SAFETY_INDICATORS90.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
