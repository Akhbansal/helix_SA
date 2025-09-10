
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_RACE_REFERENCE',
    unique_key=['RACE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_DIM_AHRQ_RACE_REFERENCE'),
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
RACE_REF.RACE AS RACE,
RACE_REF.RACE_DESCRIPTION AS RACE_DESCRIPTION,
RACE_REF.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
RACE_REF.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref('helix_stg_monthly_premier_stg_ahrq_race_reference') }} RACE_REF

{% if is_incremental() %}
    -- WHERE   STG_CORE_PATIENT_ELEMENT.MODIFIED_DATE > (select COALESCE(max(MODIFIED_DATE), '1900-01-01') from {{this}})  -- This may not be req , pl CHECK
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
    -- AND STG_FAC_DEMOG.CHECKSUM_HASH_KEY 
{% endif %}