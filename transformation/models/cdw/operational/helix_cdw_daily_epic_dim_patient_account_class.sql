
--Model to load incremental data from DIM_PATIENT_ACCOUNT_CLASS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_PATIENT_ACCOUNT_CLASS',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_ZC_PAT_CLASS'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}", "TRUNCATE TABLE IF EXISTS {{ this }}"],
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
  COALESCE(
                (SELECT MAX(ACCOUNT_CLASS_ID)
                FROM {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT_ACCOUNT_CLASS')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY stg_zc_pat_class.ADT_PAT_CLASS_C) AS ACCOUNT_CLASS_ID,
stg_zc_pat_class.ADT_PAT_CLASS_C AS ACCOUNT_CLASS_CODE,
stg_zc_pat_class.NAME AS ACCOUNT_CLASS_DESCRIPTION,
stg_zc_pat_class.ABBR AS ACCOUNT_CLASS_ABBREVIATION,
'EPIC' AS DATA_SOURCE_NAME,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref('helix_stg_daily_epic_stg_zc_pat_class') }} stg_zc_pat_class

{% if is_incremental() %}
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        