-- tRUNCATE rELOAD
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_HOSPITAL_ACQUIRED_CONDITIONS',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_HOSPITAL_AQUIRED_CONDITIONS_REF'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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

    acq_cond_ref.CSA_HAC_ID as CSA_HAC_ID,
    acq_cond_ref.HAC_DESC as HAC_DESCRIPTION,
    COALESCE(
    (SELECT MAX(HSP_ACQUIRED_CONDITIONS_REFERENCE_ID_SK) 
    FROM {{ this }}), 0
) + ROW_NUMBER() OVER (ORDER BY CSA_HAC_ID) AS HSP_ACQUIRED_CONDITIONS_REFERENCE_ID_SK,
    -- AGE_REF.CHECKSUM_HASH_KEY AS CHECKSUM_HASH_KEY,
    acq_cond_ref.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref('helix_stg_monthly_premier_stg_prem_hospital_acquired_conditions_ref') }} acq_cond_ref

{% if is_incremental() %}

    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}