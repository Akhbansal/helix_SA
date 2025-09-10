--Model to load incremental data from FACT_BILLING_PRE_AR_SESH_EXP_MSG

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_BILLING_PRE_AR_SESH_EXP_MSG',
    unique_key=['PRE_AR_SESH_EXP_MSG_ID', 'PRE_AR_SESSION_ID', 'NATIVE_TAR_ID', 'CLAIM_SCRUB_RULE_ID', 'CLAIM_SCRUB_ERR_MSG_DESCRIPTION', 'ACTION_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_ARPB_CLM_SCRB_RSLT'),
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

WITH CTE AS (
    SELECT 
        SESS.PRE_AR_SESSION_ID,
        ARPB.NATIVE_TAR_ID,
        ARPB.CLM_SCRB_RULE_ID,
        ARPB.CLM_SCRB_ERR_MSG,
        ARPB.CLM_SCRB_AUTOFIX_YN,
        ARPB.CLM_SCRB_ERR_LEVEL,
        ARPB.CLM_SCRUB_GROUP_C,
        ARPB.CLM_SCRUB_GROUP_NAME,
        ARPB.CLM_SCRB_ACTION_C,
        ARPB.CLM_SCRB_ACTION_NAME, 
        ARPB.LAST_MODIFIED_DATE,
        COUNT(*) AS NUM_OF_MESSAGES
    FROM  
        {{ ref('helix_stg_daily_epic_stg_arpb_clm_scrb_rslt') }} ARPB
    LEFT JOIN 
        {{ source('helix_analytics_de_proj_cdw', 'FACT_PRE_AR_SESSION')}} SESS ON ARPB.NATIVE_TAR_ID = SESS.NATIVE_TAR_ID

    GROUP BY 
        SESS.PRE_AR_SESSION_ID,
        ARPB.NATIVE_TAR_ID,
        ARPB.CLM_SCRB_RULE_ID,
        ARPB.CLM_SCRB_ERR_MSG,
        ARPB.CLM_SCRB_AUTOFIX_YN,
        ARPB.CLM_SCRB_ERR_LEVEL,
        ARPB.CLM_SCRUB_GROUP_C,         
        ARPB.CLM_SCRUB_GROUP_NAME,
        ARPB.CLM_SCRB_ACTION_C,         
        ARPB.CLM_SCRB_ACTION_NAME,
        ARPB.LAST_MODIFIED_DATE
)

SELECT

    CTE.PRE_AR_SESSION_ID AS PRE_AR_SESSION_ID,
    COALESCE(
            (SELECT MAX(PRE_AR_SESH_EXP_MSG_ID)
            FROM {{ this }}), 0
    ) + ROW_NUMBER() OVER (ORDER BY CTE.NATIVE_TAR_ID) AS PRE_AR_SESH_EXP_MSG_ID,
    CTE.NATIVE_TAR_ID AS NATIVE_TAR_ID,
    CTE.CLM_SCRB_RULE_ID AS CLAIM_SCRUB_RULE_ID,
    CTE.CLM_SCRB_ERR_MSG AS CLAIM_SCRUB_ERR_MSG_DESCRIPTION,
    NULL AS CLAIM_SCRUB_FIX_VALUE,
    CTE.CLM_SCRB_AUTOFIX_YN AS CLAIM_SCRUB_AUTOFIX_YN,
    CTE.CLM_SCRB_ERR_LEVEL AS CLAIM_SCRUB_ERR_LEVEL,
    CTE.CLM_SCRUB_GROUP_C AS CLAIM_SCRUB_GROUP_CODE,
    CTE.CLM_SCRUB_GROUP_NAME AS CLAIM_SCRUB_GROUP_DESCRIPTION,
    CTE.CLM_SCRB_ACTION_C AS ACTION_CODE,
    CTE.CLM_SCRB_ACTION_NAME AS ACTION_DESCRIPTION,
    CTE.NUM_OF_MESSAGES AS NUMERATOR_OF_MESSAGES,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

FROM
    CTE

{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_BILLING_PRE_AR_SESH_EXP_MSG.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}