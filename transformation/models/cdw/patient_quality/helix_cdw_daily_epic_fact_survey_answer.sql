
--Model to load incremental data from FACT_SURVEY_ANSWER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_SURVEY_ANSWER',
    unique_key='SURVEY_ANSWER_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_SURVEY_ANSWER'),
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
    STG_CLARITY_SURVEY_ANSWER.SURVEY_ANSWER_ID AS SURVEY_ANSWER_ID,
    STG_CLARITY_SURVEY_ANSWER.RESPONSE AS RESPONSE,
    STG_CLARITY_SURVEY_ANSWER.NUMERIC_RESPONSE AS NUMERIC_RESPONSE,
    STG_CLARITY_SURVEY_ANSWER.SURVEY_QUESTION_ORDER AS SURVEY_QUESTION_ORDER,
    STG_CLARITY_SURVEY_ANSWER.SURVEY_QUESTION_ID AS SURVEY_QUESTION_ID,
    STG_CLARITY_SURVEY_ANSWER.SURVEY_NAME_ID AS SURVEY_NAME_ID,
    STG_CLARITY_SURVEY_ANSWER.SURVEY_RESPONSE_DATE AS SURVEY_RESPONSE_DATE,
    STG_CLARITY_SURVEY_ANSWER.PATIENT_ID AS PATIENT_ID,
    STG_CLARITY_SURVEY_ANSWER.INPATIENT_ID AS INPATIENT_ID,
    STG_CLARITY_SURVEY_ANSWER.SURVEY_ID AS SURVEY_ID,
    STG_CLARITY_SURVEY_ANSWER.DISCHARGE_DATE AS DISCHARGE_DATE,
    STG_CLARITY_SURVEY_ANSWER.SENTIMENT AS SENTIMENT,
    STG_CLARITY_SURVEY_ANSWER.CMS_RPT_FLAG AS CMS_RPT_FLAG,
    STG_CLARITY_SURVEY_ANSWER.SERVICE_AREA_DESCRIPTION AS SERVICE_AREA_DESCRIPTION,
    STG_CLARITY_SURVEY_ANSWER.RESPONSE_BOX AS RESPONSE_BOX,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_SURVEY_ANSWER.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    
    {{ ref("helix_stg_daily_epic_stg_clarity_survey_answer") }} STG_CLARITY_SURVEY_ANSWER

{% if is_incremental() %}
    WHERE STG_CLARITY_SURVEY_ANSWER.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_SURVEY_ANSWER.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        