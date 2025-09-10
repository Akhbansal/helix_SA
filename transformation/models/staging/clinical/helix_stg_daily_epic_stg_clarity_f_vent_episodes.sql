
--Model to load incremental data from STG_CLARITY_F_VENT_EPISODES

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_F_VENT_EPISODES',
    unique_key='VENT_START_FSD_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_F_VENT_EPISODES'),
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
    RAW_F_VENT_EPISODES.VENT_START_FSD_ID AS VENT_START_FSD_ID,
    RAW_F_VENT_EPISODES.VENT_START_FSD_LINE AS VENT_START_FSD_LINE,
    RAW_F_VENT_EPISODES.UPDATE_DATE AS UPDATE_DATE,
    RAW_F_VENT_EPISODES.INPATIENT_DATA_ID AS INPATIENT_DATA_ID,
    RAW_F_VENT_EPISODES.VENT_START_DTTM AS VENT_START_DTTM,
    RAW_F_VENT_EPISODES.START_FLO_MEAS_ID AS START_FLO_MEAS_ID,
    RAW_F_VENT_EPISODES.VENT_END_FSD_ID AS VENT_END_FSD_ID,
    RAW_F_VENT_EPISODES.VENT_END_FSD_LINE AS VENT_END_FSD_LINE,
    RAW_F_VENT_EPISODES.VENT_END_DTTM AS VENT_END_DTTM,
    RAW_F_VENT_EPISODES.END_FLO_MEAS_ID AS END_FLO_MEAS_ID,
    RAW_F_VENT_EPISODES.DELETED_YN AS DELETED_YN,
    RAW_F_VENT_EPISODES.PAT_ID AS PAT_ID,
    RAW_F_VENT_EPISODES.ASSUMED_VENT_START_DTTM AS ASSUMED_VENT_START_DTTM,
    RAW_F_VENT_EPISODES.ASSUMED_VENT_END_DTTM AS ASSUMED_VENT_END_DTTM,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_F_VENT_EPISODES.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_F_VENT_EPISODES") }} RAW_F_VENT_EPISODES
    

{% if is_incremental() %}
    WHERE RAW_F_VENT_EPISODES.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_F_VENT_EPISODES.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        