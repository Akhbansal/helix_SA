
--Model to load incremental data from STG_PROTOCOL_PERFORMED

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PROTOCOL_PERFORMED',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_bkp', 'RAW_PROTOCOL_PERFORMED'),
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
    RAW_PROTOCOL_PERFORMED.ORDER_ID AS ORDER_ID,
    RAW_PROTOCOL_PERFORMED.LINE AS LINE,
    RAW_PROTOCOL_PERFORMED.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_PROTOCOL_PERFORMED.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_PROTOCOL_PERFORMED.PROTOCOL_USER_ID AS PROTOCOL_USER_ID,
    RAW_PROTOCOL_PERFORMED.INSTANT_UTC_DTTM AS INSTANT_UTC_DTTM,
    RAW_PROTOCOL_PERFORMED.INSTANT_LOCAL_DTTM AS INSTANT_LOCAL_DTTM,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_PROTOCOL_PERFORMED.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_bkp", "RAW_PROTOCOL_PERFORMED") }} RAW_PROTOCOL_PERFORMED
    

{% if is_incremental() %}
    WHERE RAW_PROTOCOL_PERFORMED.LAST_MODIFIED_DATE > (select COALESCE(max(STG_PROTOCOL_PERFORMED.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        