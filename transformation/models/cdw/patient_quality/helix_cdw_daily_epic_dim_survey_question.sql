
--Model to load incremental data from DIM_SURVEY_QUESTION

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_SURVEY_QUESTION',
    unique_key='SURVEY_QUESTION_ID_SK',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_SURVEY_QUESTION'),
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
    STG_CLARITY_SURVEY_QUESTION.SURVEY_QUESTION_KEY AS SURVEY_QUESTION_ID_SK,
    STG_CLARITY_SURVEY_QUESTION.NAME AS CODE_NAME,
    STG_CLARITY_SURVEY_QUESTION.TEXT AS QUESTION_TEXT,
    STG_CLARITY_SURVEY_QUESTION.RESPONSE_TYPE AS RESPONSE_TYPE,
    STG_CLARITY_SURVEY_QUESTION.SERVICE AS SERVICE,
    STG_CLARITY_SURVEY_QUESTION.DOMAIN AS DOMAIN,
    STG_CLARITY_SURVEY_QUESTION.SECTION AS SECTION,
    STG_CLARITY_SURVEY_QUESTION.STANDARD AS STANDARD,
    STG_CLARITY_SURVEY_QUESTION.SCREENING AS SCREENING,
    STG_CLARITY_SURVEY_QUESTION.TOP_BOX_SCALE AS TOP_BOX_SCALE,
    STG_CLARITY_SURVEY_QUESTION.TOP_BOX_ANSWER AS TOP_BOX_ANSWER,
    STG_CLARITY_SURVEY_QUESTION.STAR_GROUP AS STAR_GROUP,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_SURVEY_QUESTION.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_survey_question") }} STG_CLARITY_SURVEY_QUESTION

{% if is_incremental() %}
    WHERE STG_CLARITY_SURVEY_QUESTION.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_SURVEY_QUESTION.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        