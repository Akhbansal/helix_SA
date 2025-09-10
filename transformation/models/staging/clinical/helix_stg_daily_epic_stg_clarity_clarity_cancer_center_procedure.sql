
--Model to load incremental data from STG_CLARITY_CANCER_CENTER_PROCEDURE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CLARITY_CANCER_CENTER_PROCEDURE',
    unique_key='PAT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_OR_LOG'),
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
        PAT.PAT_ID,
        PAT.PAT_MRN_ID,
        PAT.PAT_NAME,
        PEH.HSP_ACCOUNT_ID,
        HADL.LINE AS BILLING_DX_LINE,
        HADL.DX_ID AS BILLING_DX_ID,
        ECI.CODE AS BILLING_DX_CODE,
        EDG.DX_NAME AS BILLING_DX_DESC,
        POAL.OR_LINK_CSN,
        PE.ENC_TYPE_C,
        DET.NAME AS ENC_TYPE,
        PEH.ADT_PAT_CLASS_C,
        PC.NAME AS ADT_PAT_CLASS,
        PEH.HOSP_ADMSN_TIME,
        PEH.HOSP_DISCH_TIME,
        -- OL.LOG_ID,
        OL.OR_LOG_KEY as LOG_ID,
        -- OL.SURGERY_DATE,
        OL.PROCEDURE_DATE as SURGERY_DATE,
        VLOG.PANEL,
        VLOG.PROCEDURE_ID,
        VLOG.PROCEDURE_NM ,
        VLOG.PANEL_PRIMARY_PHYSICIAN_ID,
        VLOG.PANEL_PRIMARY_PHYSICIAN_NM,
        SER.PROV_TYPE,
        OPR.NAME AS PROV_ROLE,
        VLOG.PANEL_SERVICE_C,
        VLOG.PANEL_SERVICE_NM,
        COV.PLAN_ID,
        EPP.BENEFIT_PLAN_NAME,
        OL.LOCATION_ID as LOC_ID,
        PAT.BIRTH_DATE,
        -- EPIC_UTIL.EFN_DATEDIFF('ageyears',PAT.BIRTH_DATE, PE.CONTACT_DATE) AS AGE,
        NULL as AGE,
        SEX.NAME AS SEX,
        ADR.ADDRESS,
        PAT.CITY,
        STE.NAME AS STATE,
        CO.NAME AS COUNTY,
        OL2.INSTANT_OF_UPD_DTTM,
        HSI.RECORD_ID,
        SDM.SPECIMEN_ID,
        SDM.CASE_ID,
        LCI.CASE_NUM,
        POAL.PAT_ENC_CSN_ID,
        nvl(ORD.ORDERING_DATE, OC.RECORD_CREATE_DATE) ordering_date,
        nvl(PF.TRACKING_TIME_IN, OC.CASE_END_INSTANT) procedure_finished_dttm,
        OL.LAST_MODIFIED_DATE
    FROM {{ ref("helix_stg_daily_epic_stg_or_log") }}  OL
        JOIN {{ ref("helix_stg_daily_epic_stg_clarity_or_log_2") }} OL2 ON OL.LOG_ID=OL2.LOG_ID  -- To get INSTANT_OF_UPD_DTTM, the OR_LOG UPDATE DTTM
        JOIN  {{ ref("helix_stg_daily_epic_stg_clarity_patient") }} PAT ON OL.PAT_ID=PAT.PAT_ID
        JOIN {{ ref("helix_stg_daily_epic_stg_clarity_pat_or_adm_link") }} POAL ON OL.LOG_ID=POAL.LOG_ID  -- HOSP CSN AND LOG_ID linkage
        JOIN {{ ref("helix_stg_daily_epic_stg_or_case") }} OC ON OL.CASE_ID=OC.OR_CASE_ID
        JOIN {{ ref("helix_stg_daily_epic_stg_clarity_pat_enc") }} PE ON POAL.OR_LINK_CSN=PE.PAT_ENC_CSN_ID -- To get ENC TYPE
        JOIN {{ ref("helix_stg_daily_epic_stg_clarity_pat_enc_hsp") }} PEH ON POAL.OR_LINK_CSN=PEH.PAT_ENC_CSN_ID  -- To get PAT CLASS etc.
        JOIN {{ ref("helix_stg_daily_epic_stg_clarity_hsp_account") }}  HA ON  PEH.HSP_ACCOUNT_ID=HA.HSP_ACCOUNT_ID
        JOIN {{ ref("helix_stg_daily_epic_stg_clarity_v_log_procedures") }} VLOG ON OL.LOG_ID=VLOG.LOG_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_hsc_spec_info") }} HSI ON OL.LOG_ID=HSI.LOG_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_spec_db_main") }} SDM ON HSI.RECORD_ID=SDM.SPECIMEN_COL_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_lab_case_info") }} LCI ON SDM.CASE_ID=LCI.REQUISITION_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_disp_enc_type") }}  DET ON PE.ENC_TYPE_C=DET.DISP_ENC_TYPE_C
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_coverage") }} COV ON PE.COVERAGE_ID=COV.COVERAGE_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_epp") }}  EPP ON COV.PLAN_ID=EPP.BENEFIT_PLAN_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_pat_class") }} PC ON PEH.ADT_PAT_CLASS_C=PC.ADT_PAT_CLASS_C
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_hsp_acct_dx_list") }} HADL ON HA.HSP_ACCOUNT_ID=HADL.HSP_ACCOUNT_ID AND HADL.LINE=1
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_edg_current_icd10") }} ECI ON HADL.DX_ID=ECI.DX_ID AND ECI.LINE=HADL.LINE
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_edg") }} EDG ON ECI.DX_ID=EDG.DX_ID -- Added on 6/18/2021
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_ser") }} SER ON VLOG.PANEL_PRIMARY_PHYSICIAN_ID=SER.PROV_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_or_proc") }} OP ON VLOG.PROCEDURE_ID=OP.OR_PROC_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_sex") }} SEX ON SEX.RCPT_MEM_SEX_C = PAT.SEX_C
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_county") }} CO ON CO.COUNTY_C = PAT.COUNTY_C
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_pat_address") }} ADR ON ADR.PAT_ID = PAT.PAT_ID AND ADR.LINE = 1
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_state") }}  STE ON STE.STATE_C = PAT.STATE_C
        -- LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_ser") }} SER1 ON VLOG.PANEL_PRIMARY_PHYSICIAN_ID=SER1.PROV_ID --Added on 6/24/2021 changed Alias name to SER1--Kiran A03072023
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_or_log_all_surg") }} OLAS ON VLOG.PANEL_PRIMARY_PHYSICIAN_ID=OLAS.SURG_ID AND OL.LOG_ID=OLAS.LOG_ID AND OLAS.LINE=1 --Added on 6/24/2021
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_or_panel_role") }} OPR ON OLAS.ROLE_C=OPR.ROLE_C --Added on 6/24/2021 
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_or_case_order_ids") }} OO ON OC.OR_CASE_ID = OO.CASE_ID --AH Update
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_order_proc") }} ORD ON OO.ORDER_ID = ORD.ORDER_PROC_ID AND ORD.ORDER_TYPE_C = 78 --AH Update
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_or_log_case_times") }} PF ON OL.LOG_ID = PF.CM_LOG_OWNER_ID AND TRACK_EVENT_TYPE_C = '390' --AH Update

    WHERE
        POAL.LOG_ID IS NOT NULL AND
        OC.CASE_PROGRESS_C IS NOT NULL AND
        PEH.HOSP_ADMSN_TIME is NOT NULL AND
        OL.PROCEDURE_DATE IS NOT NULL 
        -- AND $$LogHistorical OL2.INSTANT_OF_UPD_DTTM >=TO_DATE('$$LoadDate','YYYYMMDD HH24:MI') - $$LagDays 


)
SELECT 
    CTE.PAT_ID AS PAT_ID,
    CTE.PAT_MRN_ID AS PAT_MRN_ID,
    CTE.PAT_NAME AS PAT_NAME,
    CTE.HSP_ACCOUNT_ID AS HSP_ACCT_ID,
    CTE.BILLING_DX_LINE AS BILLING_DX_LINE,
    CTE.BILLING_DX_ID AS BILLING_DX_ID,
    CTE.BILLING_DX_CODE AS BILLING_DX_CODE,
    CTE.BILLING_DX_DESC AS BILLING_DX_DESC,
    NULL AS CANCER_STAGE,
    CTE.OR_LINK_CSN AS PAT_ENC_CSN_ID,
    CTE.ENC_TYPE_C AS ENC_TYPE_C,
    CTE.ENC_TYPE AS ENC_TYPE,
    CTE.ADT_PAT_CLASS_C AS ADT_PAT_CLASS_C,
    CTE.ADT_PAT_CLASS AS ADT_PAT_CLASS,
    CTE.HOSP_ADMSN_TIME AS HOSP_ADMSN_TIME,
    CTE.HOSP_DISCH_TIME AS HOSP_DISCH_TIME,
    CTE.LOG_ID AS LOG_ID,
    CTE.SURGERY_DATE AS SURGERY_DATE,
    CTE.PANEL AS PANEL,
    NULL AS OR_PROC_LINE,
    CTE.PROCEDURE_ID AS OR_PROC_ID,
    CTE.PROCEDURE_NM AS PROC_NAME,
    NULL AS OR_PROV_LINE,
    CTE.PANEL_PRIMARY_PHYSICIAN_ID AS OR_PROV_ID,
    CTE.PANEL_PRIMARY_PHYSICIAN_NM AS PROV_NAME,
    CTE.PROV_TYPE AS PROV_TYPE,
    CTE.PROV_ROLE AS OR_PROV_ROLE,
    CTE.PANEL_SERVICE_C AS SERVICE_C,
    CTE.PANEL_SERVICE_NM AS OR_PROV_SERVICE,
    CTE.PLAN_ID AS BENEFIT_PLAN_ID,
    CTE.BENEFIT_PLAN_NAME AS BENEFIT_PLAN_NAME,
    CTE.LOC_ID AS LOC_ID,
    CTE.BIRTH_DATE AS BIRTH_DATE,
    CTE.AGE AS AGE,
    CTE.SEX AS SEX,
    CTE.ADDRESS AS ADDRESS,
    CTE.CITY AS CITY,
    CTE.STATE AS STATE,
    CTE.COUNTY AS COUNTY,
    NULL AS INTRDSCPLNRY_TEAM,
    CTE.INSTANT_OF_UPD_DTTM AS OR_LOG_UPDATE_DTTM,
    CTE.RECORD_ID AS RECORD_ID,
    CTE.SPECIMEN_ID AS SPCMN_ID,
    CTE.CASE_ID AS CASE_ID,
    CTE.CASE_NUM AS CASE_NUM,
    CTE.PAT_ENC_CSN_ID AS SURG_CSN,
    CTE.ordering_date AS CASE_REQUEST_ORDER_DATETIME,
    CTE.procedure_finished_dttm AS PROCEDURE_FINISHED_DTTM,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE
    
{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_CLARITY_CANCER_CENTER_PROCEDURE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        