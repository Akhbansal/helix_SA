
--Model to load incremental data from FACT_AGENT_PAC_CALL

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_AGENT_PAC_CALL',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CISCO_AGENT_PAC_CALL'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","{{ set_query_tagging() }}","TRUNCATE TABLE {{this}}"],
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
    --(SELECT CASE WHEN MAX(EVENT_ID)=NULL THEN 1 ELSE MAX(EVENT_ID)+1 END AS EVENT_ID FROM {{this}}) AS EVENT_ID,
    COALESCE(
                (SELECT MAX(EVENT_ID)
                FROM {{this}}), 1
        ) + ROW_NUMBER() OVER (ORDER BY LAST_MODIFIED_DATE) AS EVENT_ID,
    STG_CISCO_AGENT_PAC_CALL.EVENTDUR AS EVENT_DURATION,
    STG_CISCO_AGENT_PAC_CALL.ANI AS AUTOMATED_NUMBER_IDENTIFICATION,
    STG_CISCO_AGENT_PAC_CALL.APPNAME AS APP_NAME,
    STG_CISCO_AGENT_PAC_CALL.CONTACT_NAME AS CONTACT_NAME,
    STG_CISCO_AGENT_PAC_CALL.XFERSTATUS AS TRANSFER_STATUS,
    STG_CISCO_AGENT_PAC_CALL.EVENTDISPOSITION AS EVENT_DISPOSITION,
    STG_CISCO_AGENT_PAC_CALL.WAITTIME AS WAIT_TIME,
    STG_CISCO_AGENT_PAC_CALL.TALKTIME AS TALK_TIME,
    STG_CISCO_AGENT_PAC_CALL.HOLDTIME AS HOLD_TIME,
    STG_CISCO_AGENT_PAC_CALL.WRAPTIME AS WRAP_TIME,
    STG_CISCO_AGENT_PAC_CALL.DISCALLTYPE AS DIS_CALL_TYPE,
    STG_CISCO_AGENT_PAC_CALL.DISDISPOSITION AS DIS_DISPOSITION,
    STG_CISCO_AGENT_PAC_CALL.CSAT_SCORE AS CSAT_SCORE,
    STG_CISCO_AGENT_PAC_CALL.CALL_DETAIL_LINK AS CALL_DETAIL_LINK,
    STG_CISCO_AGENT_PAC_CALL.DATEKEY AS CALL_DATE,
    STG_CISCO_AGENT_PAC_CALL.AGENT_ORGANIZATION AS AGENT_ORGANIZATION,
    STG_CISCO_AGENT_PAC_CALL.AGENTKEY AS AGENT_ID,
    STG_CISCO_AGENT_PAC_CALL.AGENTNAME AS AGENT_NAME,
    STG_CISCO_AGENT_PAC_CALL.AGENTTEAM AS AGENT_TEAM,
    STG_CISCO_AGENT_PAC_CALL.DEPARTMENT AS DEPARTMENT_NAME,
    STG_CISCO_AGENT_PAC_CALL.EVENTTYPE AS EVENT_TYPE,
    STG_CISCO_AGENT_PAC_CALL.EVENTEND AS EVENT_END,
    STG_CISCO_AGENT_PAC_CALL.EVENTDATE AS EVENT_DATE,
    STG_CISCO_AGENT_PAC_CALL.EVENTSTART AS EVENT_START,
    'CISCO' AS DATA_SOURCE_NAME,
    STG_CISCO_AGENT_PAC_CALL.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_cisco_agent_pac_call") }} STG_CISCO_AGENT_PAC_CALL
    
{% if is_incremental() %}
    WHERE --STG_CISCO_AGENT_PAC_CALL.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_AGENT_PAC_CALL.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
       {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        