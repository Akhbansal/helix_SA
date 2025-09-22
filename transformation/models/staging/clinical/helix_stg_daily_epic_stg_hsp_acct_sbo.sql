--Model to load incremental data from STG_HSP_ACCT_SBO
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
{{ config(
materialized='incremental',
alias='STG_HSP_ACCT_SBO',
unique_key=[],
pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
    source('helix_analytics_de_proj_raw', 'RAW_HSP_ACCT_SBO') ,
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
RAW_HSP_ACCT_SBO.HSP_ACCOUNT_ID,
RAW_HSP_ACCT_SBO.CM_PHY_OWNER_ID,
RAW_HSP_ACCT_SBO.CM_LOG_OWNER_ID,
RAW_HSP_ACCT_SBO.SBO_TOT_BALANCE,
RAW_HSP_ACCT_SBO.SBO_TOTAL_CHARGES,
RAW_HSP_ACCT_SBO.SBO_TOTAL_PAYMENTS,
RAW_HSP_ACCT_SBO.SBO_TOTAL_ADJ,
RAW_HSP_ACCT_SBO.SBO_PREBILL_BALANC,
RAW_HSP_ACCT_SBO.SBO_INS_BALANCE,
RAW_HSP_ACCT_SBO.SBO_UND_BALANCE,
RAW_HSP_ACCT_SBO.SBO_SP_BAL,
RAW_HSP_ACCT_SBO.SBO_BAD_DEBT_BAL,
RAW_HSP_ACCT_SBO.SBO_HAR_TYPE_C,
RAW_HSP_ACCT_SBO.SBO_NULL_SRC_HAR_ID,
'EPIC' AS DATA_SOURCE_NAME,
RAW_HSP_ACCT_SBO.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
{{ source("helix_analytics_de_proj_raw", "RAW_HSP_ACCT_SBO") }} RAW_HSP_ACCT_SBO

{% if is_incremental() %}
WHERE RAW_HSP_ACCT_SBO.LAST_MODIFIED_DATE > (select COALESCE(max(STG_HSP_ACCT_SBO.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}