
--Model to load incremental data from STG_CISCO_AGENT_EVENT_DETAIL

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CISCO_AGENT_EVENT_DETAIL',
    unique_key=['RECOVERYKEY'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_cisco', 'RAW_T_AGENT_EVENT_DETAIL'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name'),'DATETIME'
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
   COALESCE((SELECT MAX(AGENT_EVENT_DETAIL_KEY) from {{this}}),0)
    + ROW_NUMBER() OVER (ORDER BY RecoveryKey) AS AGENT_EVENT_DETAIL_KEY,
    RAW_T_AGENT_EVENT_DETAIL.DATETIME AS DATETIME,
    RAW_T_AGENT_EVENT_DETAIL.MRDomainID AS MRDOMAINID,
    RAW_T_AGENT_EVENT_DETAIL.TimeZone AS TIMEZONE,
    RAW_T_AGENT_EVENT_DETAIL.LoginDateTime AS LOGINDATETIME,
    RAW_T_AGENT_EVENT_DETAIL.Event AS EVENT,
    RAW_T_AGENT_EVENT_DETAIL.RecoveryKey AS RECOVERYKEY,
    RAW_T_AGENT_EVENT_DETAIL.Duration AS DURATION,
    RAW_T_AGENT_EVENT_DETAIL.ReasonCode AS REASONCODE,
    RAW_T_AGENT_EVENT_DETAIL.DbDateTime AS DBDATETIME,
    RAW_T_AGENT_EVENT_DETAIL.SkillTargetID AS SKILLTARGETID,
    'CISCO' AS DATA_SOURCE_NAME,
    RAW_T_AGENT_EVENT_DETAIL.DATETIME AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_cisco", "RAW_T_AGENT_EVENT_DETAIL") }} RAW_T_AGENT_EVENT_DETAIL
    

{% if is_incremental() %}

  WHERE RAW_T_AGENT_EVENT_DETAIL.DATETIME > (select COALESCE(max(STG_CISCO_AGENT_EVENT_DETAIL.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND  {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}

        