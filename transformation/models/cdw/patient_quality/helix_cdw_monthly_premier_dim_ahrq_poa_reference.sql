-- tRUNCATE rELOAD
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_POA_REFERENCE',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_ICD_DIAG_POA_REFERENCE'),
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

    acq_cond_ref.ICD_DIAGNOSIS_POA as ICD_DIAGNOSIS_POA ,
    acq_cond_ref.ICD_DIAGNOSIS_POA_DESC	as ICD_DIAGNOSIS_POA_DESCRIPTION,
    
    (SELECT CASE WHEN MAX(ICD_DIAGNOSIS_POA_REFERENCE_ID_SK) IS NULL THEN 1 ELSE MAX(ICD_DIAGNOSIS_POA_REFERENCE_ID_SK)+1 END AS ICD_DIAGNOSIS_POA_REFERENCE_ID_SK FROM {{this}}) AS ICD_DIAGNOSIS_POA_REFERENCE_ID_SK,
    -- AGE_REF.CHECKSUM_HASH_KEY AS CHECKSUM_HASH_KEY,
    acq_cond_ref.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
    acq_cond_ref.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref('helix_stg_monthly_premier_stg_prem_icd_diag_poa_reference') }} acq_cond_ref

{% if is_incremental() %}

    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}