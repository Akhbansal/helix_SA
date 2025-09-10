
--Model to load incremental data from STG_CLARITY_PAT_ACCT_CVG

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PAT_ACCT_CVG',
    unique_key='PAT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_PAT_ACCT_CVG'),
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
    RAW_PAT_ACCT_CVG.PAT_ID AS PAT_ID,
    RAW_PAT_ACCT_CVG.LINE AS LINE,
    RAW_PAT_ACCT_CVG.ACCOUNT_ID AS ACCOUNT_ID,
    RAW_PAT_ACCT_CVG.SERV_AREA_ID AS SERV_AREA_ID,
    RAW_PAT_ACCT_CVG.ACCOUNT_TYPE_C AS ACCOUNT_TYPE_C,
    RAW_PAT_ACCT_CVG.TYPE_LINE_NUM AS TYPE_LINE_NUM,
    RAW_PAT_ACCT_CVG.ACCOUNT_ACTIVE_YN AS ACCOUNT_ACTIVE_YN,
    RAW_PAT_ACCT_CVG.COVERAGE_ID AS COVERAGE_ID,
    RAW_PAT_ACCT_CVG.FIN_CLASS AS FIN_CLASS,
    RAW_PAT_ACCT_CVG.PAYOR_ID AS PAYOR_ID,
    RAW_PAT_ACCT_CVG.PLAN_ID AS PLAN_ID,
    RAW_PAT_ACCT_CVG.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_PAT_ACCT_CVG.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_PAT_ACCT_CVG.GUAR_PAT_REL AS GUAR_PAT_REL,
    RAW_PAT_ACCT_CVG.ACCT_PRIM_EPSD_ID AS ACCT_PRIM_EPSD_ID,
    RAW_PAT_ACCT_CVG.ACCT_COMMENT AS ACCT_COMMENT,
    RAW_PAT_ACCT_CVG.ACCT_PRIM_CLAIM_ID AS ACCT_PRIM_CLAIM_ID,
    RAW_PAT_ACCT_CVG.ACCT_ADDR_LNK_YN AS ACCT_ADDR_LNK_YN,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_PAT_ACCT_CVG.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_PAT_ACCT_CVG") }} RAW_PAT_ACCT_CVG
    

{% if is_incremental() %}
    WHERE RAW_PAT_ACCT_CVG.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_PAT_ACCT_CVG.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        