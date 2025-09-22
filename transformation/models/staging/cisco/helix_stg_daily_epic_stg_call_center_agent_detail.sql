--Model to load incremental data from STG_CALL_CENTER_AGENT_DETAIL
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}

{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CALL_CENTER_AGENT_DETAIL',
    unique_key=['RECOVERYKEY'],
    pre_hook=["{{ get_materialization() }}", 
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CISCO_AGENT_EVENT_DETAIL'),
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
   -- COALESCE(
    ---    (SELECT MAX(AGENT_EVENT_DETAIL_KEY) FROM {{ this }}), 0) 
    --  + ROW_NUMBER() OVER (ORDER BY RECOVERYKEY) AS AGENT_EVENT_DETAIL_KEY,
    STG_CISCO_AGENT_EVENT_DETAIL.DATETIME AS DATETIME,
    STG_CISCO_AGENT_EVENT_DETAIL.MRDOMAINID AS MRDOMAINID,
    STG_CISCO_AGENT_EVENT_DETAIL.TIMEZONE AS TIMEZONE,
    STG_CISCO_AGENT_EVENT_DETAIL.LOGINDATETIME AS LOGINDATETIME,
    STG_CISCO_AGENT_EVENT_DETAIL.EVENT AS EVENT,
    STG_CISCO_AGENT_EVENT_DETAIL.RECOVERYKEY AS RECOVERYKEY,
    STG_CISCO_AGENT_EVENT_DETAIL.DURATION AS DURATION,
    STG_CISCO_AGENT_EVENT_DETAIL.REASONCODE AS REASONCODE,
    STG_CISCO_AGENT_EVENT_DETAIL.DBDATETIME AS DBDATETIME,
    STG_CISCO_AGENT_EVENT_DETAIL.SKILLTARGETID AS SKILLTARGETID,
    DIM_CALL_CENTER_AGENT.AGENT_ID_SK AS AGENT_KEY,
    DIM_DATE.DATE_KEY AS DATE_KEY,
    DIM_TIME_OF_DAY.TIME_OF_DAY_KEY AS TIME_OF_DAY,
    DIM_CALL_CENTER_IDLE_CODE.CALL_CENTER_IDLE_ID_SK AS IDLE_CODE_KEY,
    'CISCO' AS DATA_SOURCE_NAME,
    STG_CISCO_AGENT_EVENT_DETAIL.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
   --dense_rank () OVER (PARTITION BY DIM_CALL_CENTER_IDLE_CODE.REASON_CODE ORDER BY DIM_CALL_CENTER_IDLE_CODE.DESCRIPTION DESC) AS IDLE_rank,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

FROM

    {{ ref('helix_stg_daily_epic_stg_cisco_agent_event_detail') }} STG_CISCO_AGENT_EVENT_DETAIL

   LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CALL_CENTER_AGENT') }}  
	ON DIM_CALL_CENTER_AGENT.NATIVE_SOURCE_ID = STG_CISCO_AGENT_EVENT_DETAIL.SKILLTARGETID
    
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DATE' ) }} DIM_DATE
        ON TRUNC(STG_CISCO_AGENT_EVENT_DETAIL.DATETIME, 'DAY') = DIM_DATE.ACTUAL_DATE

    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_TIME_OF_DAY' ) }} DIM_TIME_OF_DAY 
        ON DIM_TIME_OF_DAY.HOUR_NUMBER = TO_NUMBER(TO_CHAR(STG_CISCO_AGENT_EVENT_DETAIL.DATETIME,'HH24')) AND DIM_TIME_OF_DAY.MINUTE_NUMBER = TO_NUMBER(TO_CHAR(STG_CISCO_AGENT_EVENT_DETAIL.DATETIME,'MI')) 

    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CALL_CENTER_IDLE_CODE' ) }} DIM_CALL_CENTER_IDLE_CODE
        ON DIM_CALL_CENTER_IDLE_CODE.REASON_CODE = STG_CISCO_AGENT_EVENT_DETAIL.REASONCODE




{% if is_incremental() %}

    where STG_CISCO_AGENT_EVENT_DETAIL.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CALL_CENTER_AGENT_DETAIL.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})

   --- AND (select IDLE_rank from {{this}}) = '1'

    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}
