
--Model to load incremental data from STG_CLARITY_INFECTIONS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_INFECTIONS',
    unique_key='INFECTION_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_INFECTIONS'),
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
    RAW_CLARITY_INFECTIONS.INFECTION_ID AS INFECTION_ID,
    RAW_CLARITY_INFECTIONS.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_CLARITY_INFECTIONS.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_CLARITY_INFECTIONS.RECORD_STATUS_C AS RECORD_STATUS_C,
    RAW_CLARITY_INFECTIONS.INFECTION_RECORD_TYPE_C AS INFECTION_RECORD_TYPE_C,
    RAW_CLARITY_INFECTIONS.PAT_ID AS PAT_ID,
    RAW_CLARITY_INFECTIONS.PAT_ENC_CSN_ID AS PAT_ENC_CSN_ID,
    RAW_CLARITY_INFECTIONS.INFECTION_TYPE_C AS INFECTION_TYPE_C,
    RAW_CLARITY_INFECTIONS.INF_STATUS_C AS INF_STATUS_C,
    RAW_CLARITY_INFECTIONS.HOW_ADDED_C AS HOW_ADDED_C,
    RAW_CLARITY_INFECTIONS.ADD_UTC_DTTM AS ADD_UTC_DTTM,
    RAW_CLARITY_INFECTIONS.ADD_USER_ID AS ADD_USER_ID,
    RAW_CLARITY_INFECTIONS.RESOLVE_UTC_DTTM AS RESOLVE_UTC_DTTM,
    RAW_CLARITY_INFECTIONS.RESOLVE_USER_ID AS RESOLVE_USER_ID,
    RAW_CLARITY_INFECTIONS.EXPIRATION_DATE AS EXPIRATION_DATE,
    RAW_CLARITY_INFECTIONS.DOESNT_EXPIRE_YN AS DOESNT_EXPIRE_YN,
    RAW_CLARITY_INFECTIONS.REVIEW_DATE AS REVIEW_DATE,
    RAW_CLARITY_INFECTIONS.ONSET_DATE AS ONSET_DATE,
    RAW_CLARITY_INFECTIONS.COMMENTS AS COMMENTS,
    RAW_CLARITY_INFECTIONS.SPECIMEN_TYPE_C AS SPECIMEN_TYPE_C,
    RAW_CLARITY_INFECTIONS.SPECIMEN_SOURCE_C AS SPECIMEN_SOURCE_C,
    RAW_CLARITY_INFECTIONS.RECORD_CREATION_DATE AS RECORD_CREATION_DATE,
    RAW_CLARITY_INFECTIONS.ADD_LOCAL_DTTM AS ADD_LOCAL_DTTM,
    RAW_CLARITY_INFECTIONS.RESOLVE_LOCAL_DTTM AS RESOLVE_LOCAL_DTTM,
    RAW_CLARITY_INFECTIONS.ISOLATION_LINKS_CALCULATED_YN AS ISOLATION_LINKS_CALCULATED_YN,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_INFECTIONS.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_INFECTIONS") }} RAW_CLARITY_INFECTIONS
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_INFECTIONS.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_INFECTIONS.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        