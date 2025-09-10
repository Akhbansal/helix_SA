
--Model to load incremental data from STG_CLARITY_PROVIDER_SPECIALTY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PROVIDER_SPECIALTY',
    unique_key='PROVIDER_SPECIALTY_ID_SK',
    pre_hook=["{{ get_materialization() }}",
    "{{ set_query_tagging() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_PROVIDER_SPECIALTY'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}"],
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
    RAW_CLARITY_PROVIDER_SPECIALTY.NATIVE_PROVIDER_SPECIALTY_ID AS NATIVE_PROVIDER_SPECIALTY_ID,
    RAW_CLARITY_PROVIDER_SPECIALTY.PROVIDER_SPECIALTY_DESCRIPTION AS PROVIDER_SPECIALTY_DESCRIPTION,
    RAW_CLARITY_PROVIDER_SPECIALTY.PROVIDER_SPECIALTY_ID_SK AS PROVIDER_SPECIALTY_ID_SK,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_PROVIDER_SPECIALTY.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_PROVIDER_SPECIALTY") }} RAW_CLARITY_PROVIDER_SPECIALTY
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_PROVIDER_SPECIALTY.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_PROVIDER_SPECIALTY.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        