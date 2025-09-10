
--Model to load incremental data from STG_CLARITY_PG_RESPONSE_ANALYSIS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PG_RESPONSE_ANALYSIS',
    unique_key='RESPONSE_ANALYSIS_KEY',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_PG_RESPONSE_ANALYSIS'),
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
    RAW_CLARITY_PG_RESPONSE_ANALYSIS.RESPONSE_ANALYSIS_KEY AS RESPONSE_ANALYSIS_KEY,
    RAW_CLARITY_PG_RESPONSE_ANALYSIS.PATIENT_LEVEL_DATA_KEY AS PATIENT_LEVEL_DATA_KEY,
    RAW_CLARITY_PG_RESPONSE_ANALYSIS.VARNAME AS VARNAME,
    RAW_CLARITY_PG_RESPONSE_ANALYSIS.VALUE AS VALUE,
    RAW_CLARITY_PG_RESPONSE_ANALYSIS.SENTIMENT AS SENTIMENT,
    RAW_CLARITY_PG_RESPONSE_ANALYSIS.SOURCE_SYSTEM AS SOURCE_SYSTEM,
    RAW_CLARITY_PG_RESPONSE_ANALYSIS.ETL_PROCESS AS ETL_PROCESS,
    RAW_CLARITY_PG_RESPONSE_ANALYSIS.EDW_CREATE_JOB_ID AS EDW_CREATE_JOB_ID,
    RAW_CLARITY_PG_RESPONSE_ANALYSIS.EDW_CREATE_DTTM AS EDW_CREATE_DTTM,
    RAW_CLARITY_PG_RESPONSE_ANALYSIS.CURRENT_IND AS CURRENT_IND,
    RAW_CLARITY_PG_RESPONSE_ANALYSIS.NUMERIC_VALUE AS NUMERIC_VALUE,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_PG_RESPONSE_ANALYSIS.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_PG_RESPONSE_ANALYSIS") }} RAW_CLARITY_PG_RESPONSE_ANALYSIS
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_PG_RESPONSE_ANALYSIS.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_PG_RESPONSE_ANALYSIS.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        