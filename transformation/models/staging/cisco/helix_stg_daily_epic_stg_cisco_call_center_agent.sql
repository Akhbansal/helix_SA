
--Model to load incremental data from STG_CISCO_CALL_CENTER_AGENT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CISCO_CALL_CENTER_AGENT',
    unique_key=['CISCO_FULL_NAME','TEAM'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_cisco','RAW_V_AGENTMAPPING_V2'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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

WITH CTE AS (
    SELECT DISTINCT 
        ag.CISCO_PERIPHERALNUMBER
	, ag.CISCO_LOGINNAME
	, ag.CISCOPERSONID
	, ag.CISCOFULLNAME
	, ag.CISCOLAST
	, ag.CISCOFIRST
	, ag.CISCOTEAMNAME
	, ag.COMPANY
	, ag."ORGANIZATION"
	, ag.TEAM
	, NVL(ag.CISCOSKILLTARGETID,0) CISCOSKILLTARGETID
	, ag.DEPARTMENT
    , CURRENT_TIMESTAMP() AS LAST_MODIFIED_DATE
 
FROM  {{ source('helix_analytics_de_proj_raw_cisco','RAW_V_AGENTMAPPING_V2')}} ag  

UNION 

SELECT 
 	 distinct  
         NVL(ag.CISCO_PERIPHERALNUMBER,'Unspecified')
	,  NVL(ag.CISCO_LOGINNAME,'Unspecified')
	,  NVL(ag.CISCOPERSONID, -1)
	,  NVL(ag.CISCOFULLNAME,'Unspecified')
	,  NVL(ag.CISCOLAST,'Unspecified')
	, NVL(ag.CISCOFIRST,'Unspecified')
	,  NVL(ag.CISCOTEAMNAME,'Unspecified')
	, NVL(ag.COMPANY, 'Unspecified')
	,  NVL(ag."ORGANIZATION",'Unspecified')
	,  NVL(ag.TEAM,'Unspecified')
	,  NVL(AGENTSKILLTARGETID,0)
	,  NVL(ag.DEPARTMENT,'Unspecified')
    ,  CURRENT_TIMESTAMP() AS LAST_MODIFIED_DATE
FROM {{ source('helix_analytics_de_proj_raw_cisco','RAW_T_TERMINATION_CALL_DETAIL') }} t
LEFT JOIN  {{ source('helix_analytics_de_proj_raw_cisco','RAW_V_AGENTMAPPING_V2')}} ag 
ON ag.CISCOSKILLTARGETID = t.AGENTSKILLTARGETID
WHERE (ag.CISCOSKILLTARGETID IS NULL AND t.AGENTSKILLTARGETID IS NOT NULL)
)
        
SELECT 
    (SELECT CASE WHEN MAX(AGENT_ID_SK)=NULL THEN 1 ELSE MAX(AGENT_ID_SK)+1 END AS AGENT_ID_SK FROM {{this}}) AS AGENT_ID_SK,
    CTE.CISCOFIRST AS CISCO_FIRST,
    CTE.CISCOLAST AS CISCO_LAST,
    CTE.CISCOFULLNAME AS CISCO_FULL_NAME,
    CTE.COMPANY AS COMPANY,
    CTE.ORGANIZATION AS ORGANIZATION,
    CTE.TEAM AS TEAM,
    CTE.DEPARTMENT AS DEPARTMENT,
    CTE.CISCOSKILLTARGETID AS CISCO_SKILL_TARGET_ID,
    CTE.CISCO_PERIPHERALNUMBER AS CISCO_PERIPHERAL_NUMBER,
    CTE.CISCO_LOGINNAME AS CISCO_LOGIN_NAME,
    CTE.CISCOPERSONID AS CISCO_PERSON_ID,
    CTE.CISCOTEAMNAME AS CISCO_TEAM_NAME,
    'CISCO' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE
    

{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CISCO_CALL_CENTER_AGENT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        