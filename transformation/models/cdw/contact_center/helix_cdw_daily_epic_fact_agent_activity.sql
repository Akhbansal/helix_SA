--Model to load incremental data from FACT_AGENT_ACTIVITY
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
{{ config(
    materialized='incremental',
    alias='FACT_AGENT_ACTIVITY',
    unique_key=['RECOVERY_ID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CALL_CENTER_AGENT_DETAIL'),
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
      COALESCE(
       (SELECT MAX(AGENT_EVENT_DETAIL_ID) FROM {{ this }}), 0) 
       + ROW_NUMBER() OVER (ORDER BY RECOVERYKEY) AS AGENT_EVENT_DETAIL_ID,
    STG_CALL_CENTER_AGENT_DETAIL.AGENT_KEY AS AGENT_ID,
    CAST(STG_CALL_CENTER_AGENT_DETAIL.DATETIME AS DATE) AS ACTIVITY_DATE,
    CAST(STG_CALL_CENTER_AGENT_DETAIL.DATETIME AS DATE) AS CALL_DATE,
    CAST(STG_CALL_CENTER_AGENT_DETAIL.TIME_OF_DAY AS VARCHAR) AS TIME_OF_DAY,
    STG_CALL_CENTER_AGENT_DETAIL.IDLE_CODE_KEY AS IDLE_ID,
    STG_CALL_CENTER_AGENT_DETAIL.MRDOMAINID AS MR_DOMAIN_ID,
    STG_CALL_CENTER_AGENT_DETAIL.TIMEZONE AS TIME_ZONE,
    STG_CALL_CENTER_AGENT_DETAIL.LOGINDATETIME AS LOGIN_DATETIME,
    STG_CALL_CENTER_AGENT_DETAIL.EVENT AS EVENT_NUMBER,
    STG_CALL_CENTER_AGENT_DETAIL.RECOVERYKEY AS RECOVERY_ID,
    STG_CALL_CENTER_AGENT_DETAIL.DURATION AS DURATION,
    STG_CALL_CENTER_AGENT_DETAIL.REASONCODE AS REASON_CODE,
    STG_CALL_CENTER_AGENT_DETAIL.DBDATETIME AS DB_DATETIME,
    STG_CALL_CENTER_AGENT_DETAIL.SKILLTARGETID AS SKILL_TARGET_ID_SK,
    'CISCO' AS DATA_SOURCE_NAME,
    STG_CALL_CENTER_AGENT_DETAIL.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref('helix_stg_daily_epic_stg_call_center_agent_detail') }} STG_CALL_CENTER_AGENT_DETAIL
{% if is_incremental() %}
    WHERE STG_CALL_CENTER_AGENT_DETAIL.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_AGENT_ACTIVITY.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
 