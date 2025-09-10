--Model to load incremental data from STG_OR_CASE_ALL_SURG

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_OR_CASE_ALL_SURG',
    unique_key=['OR_CASE_ID', 'LINE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_OR_CASE_ALL_SURG'),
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

    RAW_OR_CASE_ALL_SURG.OR_CASE_ID AS OR_CASE_ID,
    RAW_OR_CASE_ALL_SURG.LINE AS LINE,
    RAW_OR_CASE_ALL_SURG.SURG_ID AS SURG_ID,
    RAW_OR_CASE_ALL_SURG.ROLE_C AS ROLE_C,
    RAW_OR_CASE_ALL_SURG.SERVICE_C AS SERVICE_C,
    RAW_OR_CASE_ALL_SURG.CASE_BEGIN AS CASE_BEGIN,
    RAW_OR_CASE_ALL_SURG.CAE_END AS CAE_END,
    RAW_OR_CASE_ALL_SURG.TOTAL_LENGTH AS TOTAL_LENGTH,
    RAW_OR_CASE_ALL_SURG.PANEL AS PANEL,
    RAW_OR_CASE_ALL_SURG.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_OR_CASE_ALL_SURG.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_OR_CASE_ALL_SURG.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_OR_CASE_ALL_SURG") }} RAW_OR_CASE_ALL_SURG
    
{% if is_incremental() %}
    WHERE RAW_OR_CASE_ALL_SURG.LAST_MODIFIED_DATE > (select COALESCE(max(STG_OR_CASE_ALL_SURG.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}