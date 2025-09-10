--Model to load incremental data from STG_ARPB_CLM_SCRB_RSLT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_ARPB_CLM_SCRB_RSLT',
    unique_key=['NATIVE_TAR_ID','LINE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_ARPB_CLM_SCRB_RSLT'),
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
    
    RAW_ARPB_CLM_SCRB_RSLT.TAR_ID AS NATIVE_TAR_ID,
    COALESCE(
            (SELECT MAX(ARPB_CLM_SCRB_RSLT_KEY)
            FROM {{ this }}), 0
    ) + ROW_NUMBER() OVER (ORDER BY NATIVE_TAR_ID) AS ARPB_CLM_SCRB_RSLT_KEY,
    RAW_ARPB_CLM_SCRB_RSLT.LINE AS LINE,
    RAW_ARPB_CLM_SCRB_RSLT.CLM_SCRB_RULE_ID AS CLM_SCRB_RULE_ID,
    RAW_ARPB_CLM_SCRB_RSLT.CLM_SCRB_ERR_MSG AS CLM_SCRB_ERR_MSG,
    RAW_ARPB_CLM_SCRB_RSLT.CLM_SCRB_LINE AS CLM_SCRB_LINE,
    RAW_ARPB_CLM_SCRB_RSLT.CLM_SCRB_AUTOFIX_YN AS CLM_SCRB_AUTOFIX_YN,
    RAW_ARPB_CLM_SCRB_RSLT.CLM_SCRB_ERR_LEVEL AS CLM_SCRB_ERR_LEVEL,
    RAW_ARPB_CLM_SCRB_RSLT.CLM_SCRUB_GROUP_C AS CLM_SCRUB_GROUP_C,
    RAW_ARPB_CLM_SCRB_RSLT.CLM_SCRB_EACTION_C AS CLM_SCRB_ACTION_C,
    RAW_ARPB_CLM_SCRB_RSLT.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_ARPB_CLM_SCRB_RSLT.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_ARPB_CLM_SCRB_RSLT.CLM_SCRB_ADJ_AMOUNT AS CLM_SCRB_ADJ_AMOUNT,
    RAW_ARPB_CLM_SCRB_RSLT.CLM_SCRB_FIX_TYPE_C AS CLM_SCRB_FIX_TYPE_C,
    RAW_ARPB_CLM_SCRB_RSLT.CLM_SCRB_FIX_VALUE AS CLM_SCRB_FIX_VALUE,
    RAW_ARPB_CLM_SCRB_RSLT.CLM_SCRB_ACTION AS CLM_SCRB_ACTION,
    RAW_ARPB_CLM_SCRB_RSLT.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    RAW_ZC_CLM_SCRUB_GROUP.NAME AS CLM_SCRUB_GROUP_NAME, 
    RAW_ZC_CLM_SCRB_SYSACT.NAME AS CLM_SCRB_ACTION_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

FROM 
    {{source('helix_analytics_de_proj_raw','RAW_ARPB_CLM_SCRB_RSLT') }} RAW_ARPB_CLM_SCRB_RSLT
    LEFT JOIN 
        {{ source("helix_analytics_de_proj_raw", "RAW_ZC_CLM_SCRUB_GROUP") }} RAW_ZC_CLM_SCRUB_GROUP 
    ON 
        RAW_ARPB_CLM_SCRB_RSLT.CLM_SCRUB_GROUP_C = RAW_ZC_CLM_SCRUB_GROUP.CLM_SCRUB_GROUP_C
    LEFT JOIN 
        {{ source("helix_analytics_de_proj_raw", "RAW_ZC_CLM_SCRB_SYSACT") }} RAW_ZC_CLM_SCRB_SYSACT 
    ON 
        RAW_ARPB_CLM_SCRB_RSLT.CLM_SCRB_EACTION_C = RAW_ZC_CLM_SCRB_SYSACT.CLM_SCRB_SYS_ACT_C

{% if is_incremental() %}
    WHERE RAW_ARPB_CLM_SCRB_RSLT.LAST_MODIFIED_DATE > (select COALESCE(max(STG_ARPB_CLM_SCRB_RSLT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}