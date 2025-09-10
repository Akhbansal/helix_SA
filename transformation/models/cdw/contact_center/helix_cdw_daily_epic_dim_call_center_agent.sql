
--Model to load incremental data from DIM_CALL_CENTER_AGENT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_CALL_CENTER_AGENT',
    unique_key=['AGENT_FULL_NAME','AGENT_COMPANY','AGENT_TEAM','NATIVE_SOURCE_ID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CISCO_CALL_CENTER_AGENT'),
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
    (SELECT CASE WHEN MAX(AGENT_ID_SK)=NULL THEN 1 ELSE MAX(AGENT_ID_SK)+1 END AS AGENT_ID_SK FROM {{this}}) AS AGENT_ID_SK,
    STG_CISCO_CALL_CENTER_AGENT.CISCO_FIRST AS AGENT_FIRST_NAME,
    STG_CISCO_CALL_CENTER_AGENT.CISCO_LAST AS AGENT_LAST_NAME,
    STG_CISCO_CALL_CENTER_AGENT.CISCO_FULL_NAME AS AGENT_FULL_NAME,
    STG_CISCO_CALL_CENTER_AGENT.COMPANY AS AGENT_COMPANY,
    STG_CISCO_CALL_CENTER_AGENT.ORGANIZATION AS AGENT_ORGANIZATION,
    STG_CISCO_CALL_CENTER_AGENT.TEAM AS AGENT_TEAM,
    STG_CISCO_CALL_CENTER_AGENT.DEPARTMENT AS DEPARTMENT,
    STG_CISCO_CALL_CENTER_AGENT.CISCO_SKILL_TARGET_ID AS NATIVE_SOURCE_ID, 
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CISCO_CALL_CENTER_AGENT.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_cisco_call_center_agent") }} STG_CISCO_CALL_CENTER_AGENT
    

{% if is_incremental() %}
    WHERE STG_CISCO_CALL_CENTER_AGENT.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_CALL_CENTER_AGENT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        