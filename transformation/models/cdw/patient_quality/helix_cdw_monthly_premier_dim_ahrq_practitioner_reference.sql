-- delete before load
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_PRACTITIONER_REFERENCE',
    unique_key=['PROVIDER_NUMBER','PROVIDER_PHY_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_PRACTITIONER_REF'),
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
    PRAC_REF.PROVIDER_NUMBER  as PROVIDER_NUMBER,
    PRAC_REF.PROVIDER_PHY_CODE as PROVIDER_PHY_CODE,
    PRAC_REF.PROVIDER_PHY_NAME as PROVIDER_PHY_NAME,
    PRAC_REF.PRAC_SPECIALTY_CODE as PRAC_SPECIALTY_CODE,
    PRAC_REF.PRAC_SPECIALTY_DESC as PRAC_SPECIALTY_DESCRIPTION,

    (SELECT CASE WHEN MAX(PRACTITIONER_REF_ID_SK) IS NULL THEN 1 ELSE MAX(PRACTITIONER_REF_ID_SK)+1 END AS PRACTITIONER_REF_ID_SK FROM {{this}}) AS PRACTITIONER_REF_ID_SK,
    PRAC_REF.CHECKSUM_HASH_KEY AS CHECKSUM_HASH_KEY,
    PRAC_REF.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
    PRAC_REF.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref('helix_stg_monthly_premier_stg_prem_practitioner_ref') }} PRAC_REF

{% if is_incremental() %}

    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
    AND NOT EXISTS (SELCT 1 FROM {{this}} C WHERE C.CHECKSUM_HASH_KEY = PRAC_REF.CHECKSUM_HASH_KEY)
{% endif %}