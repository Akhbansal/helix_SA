--Model to load incremental data from STG_BUDGET_ER_VISIT_DAILY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_BUDGET_ER_VISIT_DAILY',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_exec_analysis', 'RAW_ED_BUDGET'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}", "TRUNCATE TABLE IF EXISTS {{ this }}"],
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
    TO_DATE(RAW_BUDGET_ER_VISIT_DAILY.BUDGETDATE, 'MM/DD/YYYY HH24:MI') AS BUDGET_DATE,
    TO_NUMBER(TO_CHAR(BUDGET_DATE, 'YYYYMMDD')) AS BUDGET_DATE_KEY,
    RAW_BUDGET_ER_VISIT_DAILY.FACILITYID AS FACILITY_ID,
    RAW_BUDGET_ER_VISIT_DAILY.ERSERVICEID AS ER_SERVICE_ID,
    RAW_BUDGET_ER_VISIT_DAILY.BUDGET AS BUDGET,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_exec_analysis", "RAW_ED_BUDGET") }} RAW_BUDGET_ER_VISIT_DAILY
    

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
