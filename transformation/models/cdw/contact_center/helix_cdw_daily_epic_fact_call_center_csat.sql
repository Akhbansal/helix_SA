
--Model to load incremental data from FACT_CALL_CENTER_CSAT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_CALL_CENTER_CSAT',
    unique_key=['QUESTION_NAME','NATIVE_SOURCE_ID','AGENT_ID','ANSWER'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CISCO_CALL_CENTER_CSAT'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name'),'LAST_MODIFIED_DATE'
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
    --STG_CISCO_CALL_CENTER_CSAT.CSAT_KEY AS CSAT_ID,
    COALESCE(
                (SELECT MAX(CSAT_ID)
                FROM {{ this }} ), 1
        ) + ROW_NUMBER() OVER (ORDER BY QUESTION_NAME,NATIVE_SOURCE_ID,AGENT_ID,ANSWER) AS CSAT_ID,
STG.CALL_ID, STG.AGENT_ID, STG.QUEUE_ID, STG.CALL_DATE, STG.QUESTION_NAME, STG.ANSWER, STG.NATIVE_SOURCE_ID, STG.SURVEY_UNC_PATH,
STG.DATA_SOURCE_NAME,STG.LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
from(
    SELECT 
    distinct
    STG_CISCO_CALL_CENTER_CSAT.CALL_DURABLE_KEY AS CALL_ID,
    STG_CISCO_CALL_CENTER_CSAT.AGENT_KEY AS AGENT_ID,
    STG_CISCO_CALL_CENTER_CSAT.QUEUE_KEY AS QUEUE_ID,
    STG_CISCO_CALL_CENTER_CSAT.CALL_DATE AS CALL_DATE,
    STG_CISCO_CALL_CENTER_CSAT.QUESTION_NAME AS QUESTION_NAME,
    STG_CISCO_CALL_CENTER_CSAT.ANSWER AS ANSWER,
    concat(concat(ROUTER_CALL_KEY_DAY,'||'),ROUTER_CALL_KEY) AS NATIVE_SOURCE_ID,
    STG_CISCO_CALL_CENTER_CSAT.FILENAME AS SURVEY_UNC_PATH,
    'CISCO' AS DATA_SOURCE_NAME,
    STG_CISCO_CALL_CENTER_CSAT.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
    
    
FROM
    {{ ref("helix_stg_daily_epic_stg_cisco_call_center_csat") }} STG_CISCO_CALL_CENTER_CSAT) STG
    
{% if is_incremental() %}
    WHERE STG.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_CALL_CENTER_CSAT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        