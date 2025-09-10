--Model to load incremental data to DIM_JOB_CLASS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_JOB_CLASS',
    unique_key='NATIVE_JOB_CLASS_CD',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_JOB_CLASS'),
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
    STG_CLARITY_JOB_CLASS.JOB_CLASS_CD_DESCRIPTION AS JOB_CLASS_CD_DESCRIPTION,
    (SELECT CASE WHEN MAX(JOB_CLASS_ID_SK)=NULL THEN 1 ELSE MAX(JOB_CLASS_ID_SK)+1 END AS JOB_CLASS_ID_SK FROM {{this}}) AS JOB_CLASS_ID_SK,
    STG_CLARITY_JOB_CLASS.NATIVE_JOB_CLASS_CD AS NATIVE_JOB_CLASS_CD,
    STG_CLARITY_JOB_CLASS.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
    STG_CLARITY_JOB_CLASS.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_job_class") }} STG_CLARITY_JOB_CLASS
    

{% if is_incremental() %}
    WHERE STG_CLARITY_JOB_CLASS.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
   AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }} 
{% endif %}

        