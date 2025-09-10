
-- delete before load
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_PATIENT_TYPE_REFERENCE',
    unique_key=['PCD_PATIENT_TYPE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_STNDRD_PAT_TYPE_REF'),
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
    TYP_REF.PCD_PATIENT_TYPE as PCD_PATIENT_TYPE,
    TYP_REF.PCD_PATIENT_TYPE_DESC as PCD_PATIENT_TYPE_DESCRIPTION,
    TYP_REF.PATIENT_TYPE_SUMMARY as PATIENT_TYPE_SUMMARY,
    TYP_REF.SKILLED_NURSING_INDICATOR as SKILLED_NURSING_INDICATOR,
    TYP_REF.SKILLED_NURSING_IND_DESC as SKILLED_NURSING_IND_DESCRIPTION,
    TYP_REF.PATIENT_TYPE_SUMMARY_DESC as PATIENT_TYPE_SUMMARY_DESCRIPTION,
    COALESCE(
                (SELECT MAX(PRMR_STNDRD_PATIENT_TYPE_REFERENCE_ID_SK) 
                FROM {{ this }}), 0
            ) + ROW_NUMBER() OVER (ORDER BY PCD_PATIENT_TYPE) AS PRMR_STNDRD_PATIENT_TYPE_REFERENCE_ID_SK,
    {{ dbt_utils.generate_surrogate_key(['PCD_PATIENT_TYPE_DESCRIPTION','PATIENT_TYPE_SUMMARY','SKILLED_NURSING_INDICATOR','SKILLED_NURSING_IND_DESCRIPTION','PATIENT_TYPE_SUMMARY_DESCRIPTION']) }} AS CHECKSUM_HASH_KEY,
    TYP_REF.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
    CURRENT_TIMESTAMP() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref('helix_stg_monthly_premier_stg_prem_sdrd_pat_typ_ref') }} TYP_REF

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}