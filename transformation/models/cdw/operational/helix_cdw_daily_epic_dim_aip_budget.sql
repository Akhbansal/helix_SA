--Model to load incremental data from DIM_AIP_BUDGET

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AIP_BUDGET',
    unique_key=['BUDGET_DATE', 'FACILITY_ID', 'AIP_SERVICE_GROUP_ID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_AIP_BUDGET'),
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

    STG_AIP_BUDGET.BUDGET_DATE AS BUDGET_DATE,
    TO_NUMBER(TO_CHAR(BUDGET_DATE, 'YYYYMMDD')) AS BUDGET_DATE_KEY,
    NVL(STG_AIP_BUDGET.FACILITY_ID,0) AS FACILITY_ID,
    COALESCE(
            (SELECT MAX(AIP_BUDGET_ID)
            FROM {{ this }}), 0
    ) + ROW_NUMBER() OVER (ORDER BY FACILITY_ID) AS AIP_BUDGET_ID,
    NVL(STG_AIP_BUDGET.AIP_SERVICE_GROUP_ID,0) AS AIP_SERVICE_GROUP_ID,
    LTRIM(RTRIM(STG_AIP_BUDGET.AIP_SERVICE_DESC)) AS AIP_SERVICE_DESC,
    NVL(STG_AIP_BUDGET.BUDGET, 0) AS BUDGET,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

FROM
    {{ ref('helix_stg_daily_epic_stg_aip_budget') }} STG_AIP_BUDGET

{% if is_incremental() %}
    where {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
