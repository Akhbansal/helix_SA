--Model to load incremental data from FACT_BUDGET_OR_CASE_DAILY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_BUDGET_OR_CASE_DAILY',
    unique_key=['OR_PATIENT_TYPE_ID','FACILITY_ID','BUDGET_DATE_KEY'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        ref('helix_stg_daily_epic_stg_budget_or_case_daily'),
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
    STG_BUDGET_OR_CASE_DAILY.BUDGET_DATE,
    STG_BUDGET_OR_CASE_DAILY.BUDGET_DATE_KEY,
    STG_BUDGET_OR_CASE_DAILY.DAILY_BUDGET,
    STG_BUDGET_OR_CASE_DAILY.FACILITY_ID,
    STG_BUDGET_OR_CASE_DAILY.OR_PATIENT_TYPE,
    STG_BUDGET_OR_CASE_DAILY.OR_PATIENT_TYPE_ID,
    COALESCE(
            (SELECT MAX(BUDGET_OR_CASE_DAILY_ID)
            FROM {{ this }}), 0
    ) + ROW_NUMBER() OVER (ORDER BY FACILITY_ID) AS BUDGET_OR_CASE_DAILY_ID,
    'EPIC' as DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }} 
FROM
    {{ ref('helix_stg_daily_epic_stg_budget_or_case_daily') }} STG_BUDGET_OR_CASE_DAILY
    
{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
