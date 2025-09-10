
--Model to load incremental data from DIM_INJURY_CAUSE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_INJURY_CAUSE',
    unique_key='NATIVE_CAUSE_OF_INJURY_CODE',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_CV_INJURY_CAUSE'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","{{ set_query_tagging() }}"],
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
            (SELECT MAX(CAUSE_OF_INJURY_ID_SK) 
            FROM {{ this }}), 0
        ) + ROW_NUMBER() OVER (ORDER BY STG_CLARITY_CV_INJURY_CAUSE.INJURY_CODE) AS CAUSE_OF_INJURY_ID_SK,
    STG_CLARITY_CV_INJURY_CAUSE.INJURY_CODE AS NATIVE_CAUSE_OF_INJURY_CODE,
    STG_CLARITY_CV_INJURY_CAUSE.INJURY_CAUSE AS CAUSE_OF_INJURY_CODE_DESCRIPTION,
    STG_CLARITY_CV_INJURY_CAUSE.INJURY_CAUSE_DETAIL AS CAUSE_OF_INJURY_CODE_DETAIL,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_cv_injury_cause") }} STG_CLARITY_CV_INJURY_CAUSE
    

{% if is_incremental() %}
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        