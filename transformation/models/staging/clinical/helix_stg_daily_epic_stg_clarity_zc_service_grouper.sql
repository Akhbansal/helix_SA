
--Model to load incremental data from STG_CLARITY_ZC_SERVICE_GROUPER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_ZC_SERVICE_GROUPER',
    unique_key='INTERNAL_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_ZC_SERVICE_GROUPER'),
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
    RAW_CLARITY_ZC_SERVICE_GROUPER.SERVICE_GROUPER_C AS SERVICE_GROUPER_C,
    RAW_CLARITY_ZC_SERVICE_GROUPER.NAME AS NAME,
    RAW_CLARITY_ZC_SERVICE_GROUPER.TITLE AS TITLE,
    RAW_CLARITY_ZC_SERVICE_GROUPER.ABBR AS ABBR,
    RAW_CLARITY_ZC_SERVICE_GROUPER.INTERNAL_ID AS INTERNAL_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_ZC_SERVICE_GROUPER") }} RAW_CLARITY_ZC_SERVICE_GROUPER
    

{% if is_incremental() %}
    -- WHERE RAW_CLARITY_ZC_SERVICE_GROUPER.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_ZC_SERVICE_GROUPER.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_CLARITY_ZC_SERVICE_GROUPER.INTERNAL_ID) = lower(C.INTERNAL_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        