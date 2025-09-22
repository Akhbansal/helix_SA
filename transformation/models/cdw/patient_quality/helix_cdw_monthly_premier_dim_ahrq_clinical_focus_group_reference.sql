
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_CLINICAL_FOCUS_GROUP_REFERENCE',
    unique_key=['CONFIGURATION_SUBCLASS_CODE','CONFIGURATION_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_CLINICAL_FOCUS_GRP_RFRNCE'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}",  "{{ set_query_tagging() }}"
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
    GRP_REF.CFG_SUBCLASS_CODE AS CONFIGURATION_SUBCLASS_CODE,
    GRP_REF.CFG_SUBCLASS_DESC AS CFG_SUBCLASS_DESCRIPTION,
    GRP_REF.CFG_CODE AS CONFIGURATION_CODE,
    GRP_REF.CFG_DESC AS CFG_DESCRIPTION,

    --(SELECT CASE WHEN MAX(CLINICAL_FOCUS_GROUP_REFERENCE_ID_SK) IS NULL THEN 1 ELSE MAX(CLINICAL_FOCUS_GROUP_REFERENCE_ID_SK)+1 END AS CLINICAL_FOCUS_GROUP_REFERENCE_ID_SK FROM {{this}}) AS CLINICAL_FOCUS_GROUP_REFERENCE_ID_SK,
    -- AGE_REF.CHECKSUM_HASH_KEY AS CHECKSUM_HASH_KEY,
   COALESCE(
                (SELECT MAX(CLINICAL_FOCUS_GROUP_REFERENCE_ID_SK)
                FROM {{this}}), 1
        ) + ROW_NUMBER() OVER (ORDER BY CONFIGURATION_SUBCLASS_CODE,CONFIGURATION_CODE ) AS CLINICAL_FOCUS_GROUP_REFERENCE_ID_SK,
 
   GRP_REF.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
   GRP_REF.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref('helix_stg_monthly_premier_stg_prem_clinical_focus_grp_rfrnce') }} GRP_REF

{% if is_incremental() %}

    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}