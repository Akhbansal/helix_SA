
--Model to load incremental data from STG_CISCO_CALL_CENTER_CSAT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CISCO_CALL_CENTER_CSAT',
    unique_key=['AGENT_ID','CALL_ID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_cisco', 'RAW_V_CSAT_V4'),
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
WITH CTE1 AS (
SELECT
--STG_CISCO_CALL_CENTER_CALLS.CSAT_KEY as CSAT_KEY,
STG_CISCO_CALL_CENTER_CALLS.CALL_DURABLE_KEY AS CALL_DURABLE_KEY,
STG_CISCO_CALL_CENTER_CALLS.AGENT_KEY as AGENT_KEY,
STG_CISCO_CALL_CENTER_CALLS.QUEUE_KEY as QUEUE_KEY,
NVL(STG_CISCO_CALL_CENTER_CALLS.AGENT_SKILL_TARGET_ID,-1)  AS AGENT_SKILL_TARGET_ID,
STG_CISCO_CALL_CENTER_CALLS.CALL_TYPE_ID as CALL_TYPE_ID,
STG_CISCO_CALL_CENTER_CALLS.ROUTER_CALL_KEY as ROUTER_CALL_KEY,
STG_CISCO_CALL_CENTER_CALLS.ROUTER_CALL_KEY_DAY as ROUTER_CALL_KEY_DAY,
DATE_TRUNC('Day',STG_CISCO_CALL_CENTER_CALLS.DATE_TIME) as DATE_TIME

FROM  {{ ref('helix_stg_daily_epic_stg_cisco_call_center_calls') }} STG_CISCO_CALL_CENTER_CALLS
JOIN (SELECT STG_CISCO_CALL_CENTER_CALLS.CALL_DURABLE_KEY AS CALL_DURABLE_KEY,
STG_CISCO_CALL_CENTER_CALLS.ROUTER_CALL_KEY AS ROUTER_CALL_KEY,
STG_CISCO_CALL_CENTER_CALLS.ROUTER_CALL_KEY_DAY AS ROUTER_CALL_KEY_DAY,
DATE_TRUNC('Day',DATE_TIME) AS DATE_TIME,
Max(start_date_time_UTC) AS start_date_time_UTC
FROM  {{ ref('helix_stg_daily_epic_stg_cisco_call_center_calls') }} STG_CISCO_CALL_CENTER_CALLS
WHERE AGENT_KEY<>-1 AND queue_key<>-1
AND DATE_TIME between to_date('06/22/2025 23:30:00','mm/dd/yyyy hh24:mi:ss') and to_date('$$EndDate' ,'mm/dd/yyyy hh24:mi:ss')
group by
STG_CISCO_CALL_CENTER_CALLS.CALL_DURABLE_KEY ,
STG_CISCO_CALL_CENTER_CALLS.ROUTER_CALL_KEY,
STG_CISCO_CALL_CENTER_CALLS.ROUTER_CALL_KEY_DAY,
DATE_TRUNC('Day',DATE_TIME))CTE
ON STG_CISCO_CALL_CENTER_CALLS.CALL_DURABLE_KEY=CTE.CALL_DURABLE_KEY
AND STG_CISCO_CALL_CENTER_CALLS.ROUTER_CALL_KEY=CTE.ROUTER_CALL_KEY
AND STG_CISCO_CALL_CENTER_CALLS.ROUTER_CALL_KEY_DAY=CTE.ROUTER_CALL_KEY_DAY
AND DATE_TRUNC('DAY',STG_CISCO_CALL_CENTER_CALLS.DATE_TIME)=CTE.DATE_TIME
AND STG_CISCO_CALL_CENTER_CALLS.start_date_time_UTC=CTE.start_date_time_UTC
AND AGENT_KEY<>-1 AND queue_key<>-1
WHERE STG_CISCO_CALL_CENTER_CALLS.DATE_TIME between to_date('06/22/2025 23:30:00','mm/dd/yyyy hh24:mi:ss') and to_date('06/25/2025 06:00:11' ,'mm/dd/yyyy hh24:mi:ss')
) 

SELECT 
    (SELECT CASE WHEN MAX(CSAT_KEY)=NULL THEN 1 ELSE MAX(CSAT_KEY)+1 END AS CSAT_KEY FROM {{this}}) AS CSAT_KEY,
    CTE1.CALL_DURABLE_KEY AS CALL_DURABLE_KEY,
    CTE1.QUEUE_KEY AS QUEUE_KEY,
    CTE1.AGENT_KEY AS AGENT_KEY,
    RAW_V_CSAT_V4.LOB_LANG AS LOB_LANG,
    TO_DECIMAL(RAW_V_CSAT_V4.CALLID) AS CALL_ID,
    RAW_V_CSAT_V4.ROUTERCALLKEYDAY AS ROUTER_CALL_KEY_DAY,
    RAW_V_CSAT_V4.ROUTERCALLKEY AS ROUTER_CALL_KEY,
    RAW_V_CSAT_V4.ROUTERCALLSEQUENCENUMBER AS ROUTER_CALL_KEY_SEQUENCE_NUMBE,
    RAW_V_CSAT_V4.SURVEYNAME AS SURVEY_NAME,
    RAW_V_CSAT_V4.ANI AS ANI,
    RAW_V_CSAT_V4.QUESTIONID AS QUESTION_ID,
    RAW_V_CSAT_V4.QUESTION_NAME AS QUESTION_NAME,
    --TRUNC(to_date(RAW_V_CSAT_V4.DATESTAMP,'mm/dd/yyyy')) AS CALL_DATE,
    DATE_TRUNC('DAY',TO_TIMESTAMP(RAW_V_CSAT_V4.DATESTAMP, 'MM/DD/YYYY HH24:MI:SS')) AS CALL_DATE,
    CTE1.CALL_TYPE_ID AS CALL_TYPE_ID,
    CTE1.AGENT_SKILL_TARGET_ID AS AGENT_ID,
    RAW_V_CSAT_V4.FILENAME AS FILENAME,
    RAW_V_CSAT_V4.ANSWER AS ANSWER,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_V_CSAT_V4.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source('helix_analytics_de_proj_raw_cisco','RAW_V_CSAT_V4') }} RAW_V_CSAT_V4
    LEFT JOIN CTE1 
	ON CTE1.ROUTER_CALL_KEY = TO_DECIMAL(RAW_V_CSAT_V4.ROUTERCALLKEY)  
    AND CTE1.ROUTER_CALL_KEY_DAY = TO_DECIMAL(RAW_V_CSAT_V4.ROUTERCALLKEYDAY)
	
{% if is_incremental() %}
    AND RAW_V_CSAT_V4.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CISCO_CALL_CENTER_CSAT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        