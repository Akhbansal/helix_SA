
--Model to load incremental data from STG_CLARITY_ORDER_LAST_EDIT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_ORDER_LAST_EDIT',
    unique_key='ORDER_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_ORDER_LAST_EDIT'),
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
    RAW_ORDER_LAST_EDIT.ORDER_ID AS ORDER_ID,
    RAW_ORDER_LAST_EDIT.LINE AS LINE,
    RAW_ORDER_LAST_EDIT.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_ORDER_LAST_EDIT.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_ORDER_LAST_EDIT.ORD_LST_ED_INST_TM AS ORD_LST_ED_INST_TM,
    RAW_ORDER_LAST_EDIT.ORD_LST_ED_CLIENT AS ORD_LST_ED_CLIENT,
    RAW_ORDER_LAST_EDIT.ORD_LST_ED_ACTION_C AS ORD_LST_ED_ACTION_C,
    RAW_ORDER_LAST_EDIT.ORD_LST_ED_USER_ID AS ORD_LST_ED_USER_ID,
    RAW_ORDER_LAST_EDIT.ORD_LST_ED_ORDER_SOURCE_C AS ORD_LST_ED_ORDER_SOURCE_C,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_ORDER_LAST_EDIT.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_ORDER_LAST_EDIT") }} RAW_ORDER_LAST_EDIT
    

{% if is_incremental() %}
    WHERE RAW_ORDER_LAST_EDIT.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_ORDER_LAST_EDIT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        