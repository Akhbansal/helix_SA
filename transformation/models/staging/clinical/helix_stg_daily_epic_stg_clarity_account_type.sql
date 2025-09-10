
--Model to load incremental data from STG_CLARITY_ACCOUNT_TYPE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_ACCOUNT_TYPE',
    unique_key='ACCOUNT_TYPE_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_ACCOUNT_TYPE'),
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
    RAW_CLARITY_ACCOUNT_TYPE.ACCOUNT_TYPE_DESCRIPTION AS ACCOUNT_TYPE_DESCRIPTION,
    RAW_CLARITY_ACCOUNT_TYPE.NATIVE_ACCOUNT_TYPE_ID AS NATIVE_ACCOUNT_TYPE_ID,
    RAW_CLARITY_ACCOUNT_TYPE.ACCOUNT_TYPE_ID AS ACCOUNT_TYPE_ID,
    RAW_CLARITY_ACCOUNT_TYPE.IS_ACTIVE AS IS_ACTIVE,
    RAW_CLARITY_ACCOUNT_TYPE.NATIVE_ACCOUNT_TYPE AS NATIVE_ACCOUNT_TYPE,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_ACCOUNT_TYPE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_ACCOUNT_TYPE") }} RAW_CLARITY_ACCOUNT_TYPE
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_ACCOUNT_TYPE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_ACCOUNT_TYPE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        