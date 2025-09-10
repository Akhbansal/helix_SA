
--Model to load incremental data from FACT_BUDGET_ER_VISIT_DAILY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_BUDGET_ER_VISIT_DAILY',
    unique_key=['BUDGET_DATE_KEY', 'FACILITY_ID','ER_SERVICE_ID','ADULT_PEDIATRICS_FLAG'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        ref('helix_stg_daily_epic_stg_budget_er_visit_daily'),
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

STG_BUDGET_ER_VISIT_DAILY.BUDGET_DATE AS BUDGET_DATE,
STG_BUDGET_ER_VISIT_DAILY.BUDGET_DATE_KEY AS BUDGET_DATE_KEY,
'ER Volume' AS BUDGET_TYPE,
'Daily' AS BUDGET_SUB_TYPE,
STG_BUDGET_ER_VISIT_DAILY.FACILITY_ID AS FACILITY_ID,
STG_BUDGET_ER_VISIT_DAILY.ER_SERVICE_ID AS ER_SERVICE_ID,
STG_BUDGET_ER_VISIT_DAILY.BUDGET as BUDGET,
'B' AS ADULT_PEDIATRICS_FLAG,
COALESCE(
            (SELECT MAX(BUDGET_ER_VISIT_DAILY_ID)
            FROM {{ this }}), 0
    ) + ROW_NUMBER() OVER (ORDER BY FACILITY_ID) AS BUDGET_ER_VISIT_DAILY_ID,

'EPIC' AS DATA_SOURCE_NAME,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref('helix_stg_daily_epic_stg_budget_er_visit_daily') }} STG_BUDGET_ER_VISIT_DAILY
    

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
