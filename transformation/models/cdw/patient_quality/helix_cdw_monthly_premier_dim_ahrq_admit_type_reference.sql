-- delete before load
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_ADMIT_TYPE_REFERENCE',
    unique_key=['ADMIT_TYPE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_STNDRD_ADMSN_TYP_REF'),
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
    TYP_REF.ADMIT_TYPE as ADMIT_TYPE,
    TYP_REF.ADMIT_TYPE_DESCRIPTION as ADMIT_TYPE_DESCRIPTION,
    COALESCE(
            (SELECT MAX(STNDRD_ADMITSN_TYPE_REFERENCE_ID_SK) 
            FROM {{ this }}), 0
        ) + ROW_NUMBER() OVER (ORDER BY ADMIT_TYPE) AS STNDRD_ADMITSN_TYPE_REFERENCE_ID_SK,
    TYP_REF.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
    TYP_REF.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref('helix_stg_monthly_premier_stg_prem_stndrd_admsn_typ_ref') }} TYP_REF

{% if is_incremental() %}
    WHERE TYP_REF.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_AHRQ_ADMIT_TYPE_REFERENCE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}