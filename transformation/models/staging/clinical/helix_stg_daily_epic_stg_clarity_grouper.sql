
--Model to load incremental data from STG_GROUPER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_GROUPER',
    unique_key="GROUPER_CODE",
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_internal_reporting', 'RAW_FF_FIN_GROUPER'),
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
    RAW_FF_FIN_GROUPER.GROUPER_NAME AS GROUPER_NAME,
    RAW_FF_FIN_GROUPER.GROUPER_TYPE AS GROUPER_TYPE,
    RAW_FF_FIN_GROUPER.GROUPER_CODE AS GROUPER_CODE,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_FF_FIN_GROUPER.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_internal_reporting", "RAW_FF_FIN_GROUPER") }} RAW_FF_FIN_GROUPER
    

{% if is_incremental() %}
    WHERE RAW_FF_FIN_GROUPER.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_GROUPER.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        