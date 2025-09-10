--Model to load incremental data from STG_IPADC_BUDGET

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_IPADC_BUDGET',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_exec_analysis', 'RAW_IPADC_BUDGET'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
      )}}","truncate table IF EXISTS {{this}} ","{{ set_query_tagging() }}"

    ],
    post_hook=[
    "{{ update_last_updated_timestamp(this,model.original_file_path) }}",
    "{{update_post_data_load_task_run_stats(
        this,
        var('batch_name'),
        model.original_file_path,
        'COMPLETED',
        'NA',
        var('where_clause_source_col_name') )}} "
    ]
)}}

SELECT
RAW_IPADC_BUDGET.BUDGETDATE AS BUDGETDATE,
RAW_IPADC_BUDGET.FACILITYID  AS FACILITYID,
RAW_IPADC_BUDGET.SERVICEGROUPID  AS SERVICEGROUPID,
RAW_IPADC_BUDGET.SERVICEGROUPDESC AS SERVICEGROUPDESC,
RAW_IPADC_BUDGET.ADMITBUDGET  AS ADMIT_BUDGET,
RAW_IPADC_BUDGET.DISCHARGEBUDGET  AS DISCHARGEBUDGET,
RAW_IPADC_BUDGET.LOSBUDGET  AS LOSBUDGET,
RAW_IPADC_BUDGET.CMI_TARGET  AS CMI_TARGET,
RAW_IPADC_BUDGET.CENSUSBUDGET  AS CENSUS_BUDGET, 
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }} 
FROM
    {{source('helix_analytics_de_proj_raw_exec_analysis', 'RAW_IPADC_BUDGET') }} RAW_IPADC_BUDGET

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}