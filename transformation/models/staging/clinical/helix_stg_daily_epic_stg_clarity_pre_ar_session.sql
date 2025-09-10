
--Model to load incremental data from STG_CLARITY_PRE_AR_SESSION

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PRE_AR_SESSION',
    unique_key='NATIVE_TAR_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_PRE_AR_SESSION'),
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

with CTE as (
    SELECT 
        sess.TAR_ID, sess.TX_SOURCE_C, tar.NAME AS TX_SOURCE_NAME, sess.POSTING_BATCH_NUM, sess.WORKSTATION_ID, sess.SLIDE_SCALE_PCT, sess.SLIDE_SCALE_TFR_AMT,
        sess.SLIDE_SCALE_CPY_FLG, sess.LK_IN_PCONC_VAL, sess.LK_IN_PCONC_USR_ID, sess.LK_IN_PCONC_IN_DTTM, sess.ANES_PRECON_YN, sess.IS_HPF_CHARGE_SESS, sess.SST_DISCNT_TABLE_ID, 
        sess.SST_MIN_FEE_AMT,  sess.SST_DISCNT_APPL_YN, sess.SST_OVRD_TABLE_ID, sess.SST_FLATFEE_APPL_YN, sess.SST_TABLE_RULE_ID,  sess.TX_SKIPPED_FLAG, sess.ANES_TYPE_C, typ.NAME AS ANES_TYPE_NAME,
        sess.EMERG_STAT_YN, sess.PHYSICAL_STAT_C, sts.NAME AS PHYSICAL_STAT_NAME, sess.SUP_MOD_OVRIDE_YN, sess.IND_CRNA_CHRG_FL_YN, sess.ORIGINAL_CRNA_TX, sess.FIN_DIV_ID, sess.FIN_SUBDIV_ID,
        sess.BILL_AREA_ID, pos.POS_CODE AS POS_TYPE_CODE, pos.POS_TYPE AS POS_TYPE_NAME, sess.ACCOUNT_ID, sess.PAT_ID, sess.PERF_PROV_ID, sess.BILL_PROV_ID, sess.REFERRING_PROV_ID, sess.DEPT_ID, 
        sess.POS_ID, sess.SERV_AREA_ID, sess.LOC_ID, sess.LAST_MODIFIED_DATE
    FROM {{ source("helix_analytics_de_proj_raw", "RAW_PRE_AR_SESSION") }} sess

    LEFT JOIN  {{ source("helix_analytics_de_proj_raw", "RAW_ZC_ANESTHESIA_TYPE") }} typ
    ON TYP.ANESTHESIA_TYPE_C=sess.ANES_TYPE_C
    LEFT JOIN  {{ source("helix_analytics_de_proj_raw", "RAW_ZC_CHRG_SOURCE_TAR") }} tar
    ON sess.TX_SOURCE_C=tar.CHARGE_SOURCE_C
    LEFT JOIN  {{ source("helix_analytics_de_proj_raw", "RAW_ZC_PHYSICAL_STS") }} sts
    ON sess.PHYSICAL_STAT_C=sts. PHYSICAL_STATUS_C
    LEFT JOIN  {{ ref("helix_stg_daily_epic_stg_clarity_pos") }} pos
    ON sess.POS_ID=pos.POS_ID
)
        
SELECT 
    COALESCE(
            (SELECT MAX(PRE_AR_SESSION_ID) 
            FROM {{ this}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY CTE.TAR_ID) AS PRE_AR_SESSION_ID,
    CTE.TAR_ID AS NATIVE_TAR_ID,
    CTE.TX_SOURCE_C AS TX_SOURCE_CODE,
    CTE.TX_SOURCE_NAME AS TX_SOURCE_NAME,
    CTE.POSTING_BATCH_NUM AS POSTING_BATCH_NUM,
    CTE.WORKSTATION_ID AS NATIVE_WORKSTATION_ID,
    CTE.SLIDE_SCALE_PCT AS SLIDE_SCALE_PCT,
    CTE.SLIDE_SCALE_TFR_AMT AS SLIDE_SCALE_TFR_AMT,
    CTE.SLIDE_SCALE_CPY_FLG AS SLIDE_SCALE_CPY_FLG,
    CTE.LK_IN_PCONC_VAL AS LK_IN_PCONC_VAL,
    CTE.LK_IN_PCONC_USR_ID AS NATIVE_LK_IN_PCONC_USR_ID,
    CTE.LK_IN_PCONC_IN_DTTM AS LK_IN_PCONC_IN_DTTM,
    CTE.ANES_PRECON_YN AS ANES_PRECON_YN,
    CTE.IS_HPF_CHARGE_SESS AS IS_HPF_CHARGE_SESS,
    CTE.SST_DISCNT_TABLE_ID AS NATIVE_SST_DISCNT_TABLE_ID,
    CTE.SST_MIN_FEE_AMT AS SST_MIN_FEE_AMT,
    CTE.SST_DISCNT_APPL_YN AS SST_DISCNT_APPL_YN,
    CTE.SST_OVRD_TABLE_ID AS NATIVE_SST_OVRD_TABLE_ID,
    CTE.SST_FLATFEE_APPL_YN AS SST_FLATFEE_APPL_YN,
    CTE.SST_TABLE_RULE_ID AS NATIVE_SST_TABLE_RULE_ID,
    CTE.TX_SKIPPED_FLAG AS TX_SKIPPED_FLAG,
    CTE.ANES_TYPE_C AS ANES_TYPE_CODE,
    CTE.ANES_TYPE_NAME AS ANES_TYPE_NAME,
    CTE.EMERG_STAT_YN AS EMERG_STAT_YN,
    CTE.PHYSICAL_STAT_C AS PHYSICAL_STAT_CODE,
    CTE.PHYSICAL_STAT_NAME AS PHYSICAL_STAT_NAME,
    CTE.SUP_MOD_OVRIDE_YN AS SUP_MOD_OVRIDE_YN,
    CTE.IND_CRNA_CHRG_FL_YN AS IND_CRNA_CHRG_FL_YN,
    CTE.ORIGINAL_CRNA_TX AS ORIGINAL_CRNA_TX,
    CTE.FIN_DIV_ID AS NATIVE_FIN_DIV_ID,
    CTE.FIN_SUBDIV_ID AS NATIVE_FIN_SUBDIV_ID,
    CTE.BILL_AREA_ID AS NATIVE_BILL_AREA_ID,
    CTE.POS_TYPE_CODE AS POS_TYPE_CODE,
    CTE.POS_TYPE_NAME AS POS_TYPE_NAME,
    CTE.ACCOUNT_ID AS NATIVE_ACCOUNT_ID,
    CTE.PAT_ID AS NATIVE_PAT_ID,
    CTE.PERF_PROV_ID AS NATIVE_PERF_PROV_ID,
    CTE.BILL_PROV_ID AS NATIVE_BILL_PROV_ID,
    CTE.REFERRING_PROV_ID AS NATIVE_REFERRING_PROV_ID,
    CTE.DEPT_ID AS NATIVE_DEPT_ID,
    CTE.POS_ID AS NATIVE_POS_ID,
    CTE.SERV_AREA_ID AS NATIVE_SERV_AREA_ID,
    CTE.LOC_ID AS NATIVE_LOC_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE
    

{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_PRE_AR_SESSION.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        