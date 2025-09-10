
--Model to load incremental data from STG_CLARITY_OR_LOG_CASE_TIMES

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_OR_LOG_CASE_TIMES',
    unique_key='CM_LOG_OWNER_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_OR_LOG_CASE_TIMES'),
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
    RAW_OR_LOG_CASE_TIMES.TRACKING_TIME_IN AS TRACKING_TIME_IN,
    RAW_OR_LOG_CASE_TIMES.TRACKING_TIME_OUT AS TRACKING_TIME_OUT,
    RAW_OR_LOG_CASE_TIMES.TRACKING_TIME_ELPS AS TRACKING_TIME_ELPS,
    RAW_OR_LOG_CASE_TIMES.TRACK_EVENT_TYPE_C AS TRACK_EVENT_TYPE_C,
    RAW_OR_LOG_CASE_TIMES.TRACKING_STATUS_C AS TRACKING_STATUS_C,
    RAW_OR_LOG_CASE_TIMES.TRACKING_STAT_INST AS TRACKING_STAT_INST,
    RAW_OR_LOG_CASE_TIMES.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_OR_LOG_CASE_TIMES.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_OR_LOG_CASE_TIMES.TRACKING_PAT_LOCATION_EVNT_ID AS TRACKING_PAT_LOCATION_EVNT_ID,
    RAW_OR_LOG_CASE_TIMES.TRACKING_LOCATION_ID AS TRACKING_LOCATION_ID,
    RAW_OR_LOG_CASE_TIMES.INTERVAL_EVENT_UPDATE_UTC_DTTM AS INTERVAL_EVENT_UPDATE_UTC_DTTM,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_OR_LOG_CASE_TIMES.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_OR_LOG_CASE_TIMES") }} RAW_OR_LOG_CASE_TIMES
    

{% if is_incremental() %}
    WHERE RAW_OR_LOG_CASE_TIMES.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_OR_LOG_CASE_TIMES.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        