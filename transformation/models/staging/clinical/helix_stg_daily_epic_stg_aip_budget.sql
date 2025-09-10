--Model to load incremental data from STG_AIP_BUDGET

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_AIP_BUDGET',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_exec_analysis', 'RAW_AIP_BUDGET'),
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
    TO_DATE(RAW_AIP_BUDGET.BUDGETDATE, 'MM/DD/YYYY HH24:MI') AS BUDGET_DATE,
    RAW_AIP_BUDGET.FACILITYID AS FACILITY_ID,
    RAW_AIP_BUDGET.AIP_SERVICE_GROUP_KEY AS AIP_SERVICE_GROUP_ID,
    RAW_AIP_BUDGET.AIP_SERVICE AS AIP_SERVICE_DESC,
    RAW_AIP_BUDGET.BUDGET AS BUDGET,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source('helix_analytics_de_proj_raw_exec_analysis', 'RAW_AIP_BUDGET') }} RAW_AIP_BUDGET

{% if is_incremental() %}
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
