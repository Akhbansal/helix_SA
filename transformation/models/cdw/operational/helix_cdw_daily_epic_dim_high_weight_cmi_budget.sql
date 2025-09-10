
--Model to load incremental data from DIM_HIGH_WEIGHT_CMI_BUDGET

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_HIGH_WEIGHT_CMI_BUDGET',
    unique_key=['HIGH_WT_CMI_SERVICE_ID','FACILITY_ID','BUDGET_DATE_KEY'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_HIGH_WT_CMI_BUDGET'),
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
    STG_CLARITY_HIGH_WT_CMI_BUDGET.HIGH_WT_CMI_SERVICE_ID AS HIGH_WT_CMI_SERVICE_ID,
    STG_CLARITY_HIGH_WT_CMI_BUDGET.BUDGET_DATE AS BUDGET_DATE,
    STG_CLARITY_HIGH_WT_CMI_BUDGET.BUDGET_DATE_KEY AS BUDGET_DATE_KEY,
    STG_CLARITY_HIGH_WT_CMI_BUDGET.FACILITY_ID AS FACILITY_ID,
    COALESCE(
            (SELECT MAX(HIGH_WT_CMI_BUDGET_ID)
            FROM {{ this }}), 0
    ) + ROW_NUMBER() OVER (ORDER BY FACILITY_ID) AS HIGH_WT_CMI_BUDGET_ID, 
    STG_CLARITY_HIGH_WT_CMI_BUDGET.BUDGET AS BUDGET,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_high_wt_cmi_budget") }} STG_CLARITY_HIGH_WT_CMI_BUDGET

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        