
--Model to load incremental data from STG_CLARITY_SURVEY_QUESTION

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_SURVEY_QUESTION',
    unique_key='SURVEY_QUESTION_KEY',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_PG_QUESTION'),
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
    RAW_CLARITY_PG_QUESTION.QUESTION_KEY AS SURVEY_QUESTION_KEY,
    RAW_CLARITY_PG_QUESTION.VARNAME AS NAME,
    RAW_CLARITY_PG_QUESTION.QUESTION_TEXT AS TEXT,
    RAW_CLARITY_PG_QUESTION.nan AS RESPONSE_TYPE,
    RAW_CLARITY_PG_QUESTION.SERVICE AS SERVICE,
    NULL AS DOMAIN,
    RAW_CLARITY_PG_QUESTION.SECTION AS SECTION,
    RAW_CLARITY_PG_QUESTION.STANDARD AS STANDARD,
    RAW_CLARITY_PG_QUESTION.SCREENING AS SCREENING,
    RAW_CLARITY_PG_QUESTION.TOP_BOX_SCALE AS TOP_BOX_SCALE,
    RAW_CLARITY_PG_QUESTION.TOP_BOX_ANSWER AS TOP_BOX_ANSWER,
    CASE
        WHEN VARNAME = 'CMS_10' THEN 'CLEANLINESS OF HOSPITAL ENVIRONMENT'
        WHEN VARNAME = 'CMS_11' THEN 'QUIETNESS OF HOSPITAL ENVIRONMENT'
        ELSE DOMAIN
    END AS STAR_GROUP,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_PG_QUESTION.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_PG_QUESTION") }} RAW_CLARITY_PG_QUESTION
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_PG_QUESTION.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_SURVEY_QUESTION.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        