
--Model to load incremental data from STG_CLARITY_HSP_ACCT_DX_LIST

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_HSP_ACCT_DX_LIST',
    unique_key='HSP_ACCOUNT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_HSP_ACCT_DX_LIST'),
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
    RAW_HSP_ACCT_DX_LIST.HSP_ACCOUNT_ID AS HSP_ACCOUNT_ID,
    RAW_HSP_ACCT_DX_LIST.LINE AS LINE,
    RAW_HSP_ACCT_DX_LIST.DX_ID AS DX_ID,
    RAW_HSP_ACCT_DX_LIST.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_HSP_ACCT_DX_LIST.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_HSP_ACCT_DX_LIST.DX_POA_YNU AS DX_POA_YNU,
    RAW_HSP_ACCT_DX_LIST.DX_AFFECTS_DRG_YN AS DX_AFFECTS_DRG_YN,
    RAW_HSP_ACCT_DX_LIST.DX_COMORBIDITY_YN AS DX_COMORBIDITY_YN,
    RAW_HSP_ACCT_DX_LIST.FINAL_DX_SOI_C AS FINAL_DX_SOI_C,
    RAW_HSP_ACCT_DX_LIST.FINAL_DX_ROM_C AS FINAL_DX_ROM_C,
    RAW_HSP_ACCT_DX_LIST.FINAL_DX_EXCLD_YN AS FINAL_DX_EXCLD_YN,
    RAW_HSP_ACCT_DX_LIST.FNL_DX_AFCT_SOI_YN AS FNL_DX_AFCT_SOI_YN,
    RAW_HSP_ACCT_DX_LIST.FNL_DX_AFCT_ROM_YN AS FNL_DX_AFCT_ROM_YN,
    RAW_HSP_ACCT_DX_LIST.FINAL_DX_POA_C AS FINAL_DX_POA_C,
    RAW_HSP_ACCT_DX_LIST.DX_COMORBIDITY_C AS DX_COMORBIDITY_C,
    RAW_HSP_ACCT_DX_LIST.DX_HAC_YN AS DX_HAC_YN,
    RAW_HSP_ACCT_DX_LIST.DX_TYPE_C AS DX_TYPE_C,
    RAW_HSP_ACCT_DX_LIST.DX_START_DT AS DX_START_DT,
    RAW_HSP_ACCT_DX_LIST.DX_END_DT AS DX_END_DT,
    RAW_HSP_ACCT_DX_LIST.DX_PROBLEM_ID AS DX_PROBLEM_ID,
    RAW_HSP_ACCT_DX_LIST.DX_CHRONIC_FLAG_YN AS DX_CHRONIC_FLAG_YN,
    RAW_HSP_ACCT_DX_LIST.DX_SUPP_ATC_CODE_C AS DX_SUPP_ATC_CODE_C,
    RAW_HSP_ACCT_DX_LIST.DX_HSP_PROB_FLAG_YN AS DX_HSP_PROB_FLAG_YN,
    RAW_HSP_ACCT_DX_LIST.DX_OVERRIDDEN_DX_ID AS DX_OVERRIDDEN_DX_ID,
    RAW_HSP_ACCT_DX_LIST.DX_DISPROVEN_YN AS DX_DISPROVEN_YN,
    RAW_HSP_ACCT_DX_LIST.DK_CANCER_STATUS_C AS DK_CANCER_STATUS_C,
    RAW_HSP_ACCT_DX_LIST.DX_DOCUMENTING_USER_ID AS DX_DOCUMENTING_USER_ID,
    RAW_HSP_ACCT_DX_LIST.FNL_DX_QUALIFIER_C AS FNL_DX_QUALIFIER_C,
    RAW_HSP_ACCT_DX_LIST.TERM_DX_ID AS TERM_DX_ID,
    RAW_HSP_ACCT_DX_LIST.DX_COF_C AS DX_COF_C,
    RAW_HSP_ACCT_DX_LIST.DX_COMPLEXITY_LVL AS DX_COMPLEXITY_LVL,
    RAW_HSP_ACCT_DX_LIST.COMPLEX_DX_C AS COMPLEX_DX_C,
    RAW_HSP_ACCT_DX_LIST.DX_CLASS_C AS DX_CLASS_C,
    RAW_HSP_ACCT_DX_LIST.CAUSE_DEATH_YN AS CAUSE_DEATH_YN,
    RAW_HSP_ACCT_DX_LIST.DX_CLUSTER AS DX_CLUSTER,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_HSP_ACCT_DX_LIST.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_HSP_ACCT_DX_LIST") }} RAW_HSP_ACCT_DX_LIST

    
{% if is_incremental() %}
    Where RAW_HSP_ACCT_DX_LIST.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_HSP_ACCT_DX_LIST.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

         