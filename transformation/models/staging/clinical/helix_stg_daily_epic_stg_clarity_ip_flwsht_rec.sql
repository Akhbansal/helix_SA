
--Model to load incremental data from STG_CLARITY_IP_FLWSHT_REC

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_IP_FLWSHT_REC',
    unique_key='FSD_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_IP_FLWSHT_REC'),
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
    RAW_IP_FLWSHT_REC.FSD_ID AS FSD_ID,
    RAW_IP_FLWSHT_REC.INPATIENT_DATA_ID AS INPATIENT_DATA_ID,
    RAW_IP_FLWSHT_REC.RECORD_DATE AS RECORD_DATE,
    RAW_IP_FLWSHT_REC.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_IP_FLWSHT_REC.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_IP_FLWSHT_REC.DAILY_NET AS DAILY_NET,
    RAW_IP_FLWSHT_REC.UPDATE_DATE AS UPDATE_DATE,
    RAW_IP_FLWSHT_REC.PAT_ID AS PAT_ID,
    RAW_IP_FLWSHT_REC.REC_ARCHIVED_YN AS REC_ARCHIVED_YN,
    RAW_IP_FLWSHT_REC.UNVERIFIED_DAILY_NET AS UNVERIFIED_DAILY_NET,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_IP_FLWSHT_REC.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_IP_FLWSHT_REC") }} RAW_IP_FLWSHT_REC
    

{% if is_incremental() %}
    WHERE RAW_IP_FLWSHT_REC.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_IP_FLWSHT_REC.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        