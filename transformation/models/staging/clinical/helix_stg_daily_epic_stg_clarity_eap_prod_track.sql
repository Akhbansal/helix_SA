
--Model to load incremental data from STG_CLARITY_EAP_PROD_TRACK

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_EAP_PROD_TRACK',
    unique_key='PROC_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_EAP_PROD_TRACK'),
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

SELECT 
    RAW_EAP_PROD_TRACK.PROD_UNIT_RULE_ID AS PROD_UNIT_RULE_ID,
    RAW_EAP_PROD_TRACK.PROC_ID AS PROC_ID,
    RAW_EAP_PROD_TRACK.LINE AS LINE,
    RAW_EAP_PROD_TRACK.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_EAP_PROD_TRACK.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_EAP_PROD_TRACK.USER_TYPE_C AS USER_TYPE_C,
    RAW_EAP_PROD_TRACK.PROD_UNITS AS PROD_UNITS,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_EAP_PROD_TRACK") }} RAW_EAP_PROD_TRACK
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_EAP_PROD_TRACK.PROC_ID) = lower(C.PROC_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        