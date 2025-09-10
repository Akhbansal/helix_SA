-- delete before load
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_PAT_AGE_REF',
    unique_key=['AGE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_PAT_AGE_REF'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}", "{{ set_query_tagging() }}"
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
    AGE_REF.AGE AS AGE,
    AGE_REF.AGE_GROUP1 AS AGE_GROUP1_DESCRIPTION,
    AGE_REF.AGE_GROUP2 AS AGE_GROUP2_DESCRIPTION,
    AGE_REF.AGE_GROUP3 AS AGE_GROUP3_DESCRIPTION,
    AGE_REF.AGE_GROUP4 AS AGE_GROUP4_DESCRIPTION,
    COALESCE(
                (SELECT MAX(PAT_AGE_REF_ID_SK) 
                FROM {{ this }}), 0
            ) + ROW_NUMBER() OVER (ORDER BY AGE) AS PAT_AGE_REF_ID_SK,
    AGE_REF.CHECKSUM_HASH_KEY AS CHECKSUM_HASH_KEY,
    AGE_REF.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
    CURRENT_TIMESTAMP() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref('helix_stg_monthly_premier_stg_prem_pat_age_ref') }} AGE_REF

{% if is_incremental() %}

    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
    AND NOT EXISTS (SELECT 1 FROM {{this}} C WHERE (C.AGE = AGE_REF.AGE AND C.AGE_GROUP1_DESCRIPTION = AGE_REF.AGE_GROUP1
    AND C.AGE_GROUP2_DESCRIPTION = AGE_REF.AGE_GROUP2 AND C.AGE_GROUP3_DESCRIPTION = AGE_REF.AGE_GROUP3
    AND C.AGE_GROUP4_DESCRIPTION = AGE_REF.AGE_GROUP4))

{% endif %}