-- tRUNCATE rELOAD
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_MS_DRG_REF',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_MS_DRG_REFERENCE'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}", "truncate table  IF EXISTS {{this}} ", "{{ set_query_tagging() }}"
        ],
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
drg_ref.MS_DRG_DESC	AS	MS_DRG_DESCRIPTION	,
drg_ref.MS_DRG_MDC	AS	MS_DRG_MDC	,
drg_ref.MDC_DESC	AS	MDC_DESCRIPTION	,
drg_ref.MS_DRG_BUSINESS_LINE	AS	MS_DRG_BUSINESS_LINE	,
drg_ref.MS_DRG_BUSINESS_LINE_DESC	AS	MS_DRG_BUSINESS_LINE_DESCRIPTION	,
drg_ref.MS_DRG_DTL_BUSINESS_LINE	AS	MS_DRG_DTL_BUSINESS_LINE	,
drg_ref.MS_DRG_DTL_BUSINESS_LINE_DESC	AS	MS_DRG_DTL_BUSINESS_LINE_DESCRIPTION	,
COALESCE(
    (SELECT MAX(MS_DRG_REFERENCE_ID_SK) 
    FROM {{ this }}), 0
) + ROW_NUMBER() OVER (ORDER BY MS_DRG) AS MS_DRG_REFERENCE_ID_SK,
    -- AGE_REF.CHECKSUM_HASH_KEY AS CHECKSUM_HASH_KEY,
    DRG_REF.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
    CURRENT_TIMESTAMP() AS LAST_MODIFIED_DATE,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref('helix_stg_monthly_premier_stg_prem_ms_drg_reference') }} DRG_REF

{% if is_incremental() %}

    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}