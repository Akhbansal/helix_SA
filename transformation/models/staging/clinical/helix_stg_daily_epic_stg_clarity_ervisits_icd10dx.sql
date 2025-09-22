--Model to load incremental data to STG_CLINICAL_ERVISITS_ICD10DX
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_ERVISITS_ICD10DX',
    unique_key=['ICD10DX_POS','NATIVE_ER_VISIT_ID','DIAGNOSIS_TYPE_ID','ICD10DX_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_PAT_ENC_HSP'),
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
WITH with_arv AS ( 
    SELECT /*+ PARALLEL(pat_ev,8) PARALLEL(ev,8) */
        TO_CHAR(TO_NUMBER(pat_ev.pat_enc_csn_id)) AS pat_enc_csn_id
      , ev.event_dept_id
      , ev.event_id
      , ev.line
      , ev.event_time
      , RANK() OVER(
            PARTITION BY pat_ev.pat_enc_csn_id
            ORDER BY
                pat_ev.pat_enc_csn_id
              , line
        ) AS rank
    FROM
        {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_PAT_INFO') }} pat_ev
        INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_EVENT_INFO') }} ev ON pat_ev.event_id = ev.event_id
    WHERE
        event_type = 50 -- 'Patient arrived in ED'
        AND   event_status_c IS NULL -- active records
), with_arv2  AS (
    SELECT
        TO_CHAR(TO_NUMBER(pat_ev.pat_enc_csn_id)) AS pat_enc_csn_id
      , ev.event_dept_id
      , ev.event_id
      , ev.line
      , ev.event_time
      , RANK() OVER(
            PARTITION BY pat_ev.pat_enc_csn_id
            ORDER BY
                pat_ev.pat_enc_csn_id
              , line
        ) AS rank
    FROM
        {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_PAT_INFO') }} pat_ev
        INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_EVENT_INFO') }} ev ON pat_ev.event_id = ev.event_id
    WHERE
        event_type = 50 -- 'Patient arrived in ED'
        AND   event_status_c IS NULL -- active records
) 
,ERVISITS_10DX_SQ_HSP_ACCT_DX_LIST as 
(SELECT /*+ PARALLEL(dxl,8) PARALLEL(hsp,8) PARALLEL(pe,8) PARALLEL(bc,8) PARALLEL(crs,8) PARALLEL(crs2,8) PARALLEL(lu,8) PARALLEL(with_arv,8) */ DISTINCT
    TO_CHAR(TO_NUMBER(pe.pat_enc_csn_id)) AS NativeErVisitID
  FROM
    {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_DX_LIST') }} dxl
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.hsp_account_id = dxl.hsp_account_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} pe ON pe.hsp_account_id = hsp.hsp_account_id
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_ACCT_BASECLS_HA')}} bc ON hsp.acct_basecls_ha_c = bc.acct_basecls_ha_c
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} edg ON edg.dx_id = dxl.dx_id
	LEFT JOIN with_arv ON pe.pat_enc_csn_id = with_arv.pat_enc_csn_id
                                      AND with_arv.rank = 1
  WHERE
    hsp.acct_basecls_ha_c IN (
        3
    )
  --  AND pe.pat_enc_csn_id = 4687636
    AND   (
        pe.emer_adm_date IS NOT NULL
        OR    (
            pe.adt_arrival_time IS NOT NULL
            AND   with_arv.event_time IS NOT NULL
        )
    )

UNION
SELECT /*+ PARALLEL(dxl,8) PARALLEL(hsp,8) PARALLEL(pe,8) PARALLEL(bc,8) PARALLEL(edg,8) PARALLEL(ba,8) PARALLEL(crs,8) PARALLEL(crs2,8) PARALLEL(lu,8) PARALLEL(with_arv2,8) */ DISTINCT
    TO_CHAR(TO_NUMBER(pe.pat_enc_csn_id)) AS NativeErVisitID
FROM
     {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_ADMIT_DX') }} dxl
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT')}} hsp ON hsp.hsp_account_id = dxl.hsp_account_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP')}} pe ON pe.hsp_account_id = hsp.hsp_account_id
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_ACCT_BASECLS_HA')}} bc ON hsp.acct_basecls_ha_c = bc.acct_basecls_ha_c
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} edg ON edg.dx_id = dxl.admit_dx_id
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_ACCT_BASECLS_HA') }} ba ON ba.acct_basecls_ha_c = hsp.acct_basecls_ha_c
     LEFT JOIN with_arv2 ON pe.pat_enc_csn_id = with_arv2.pat_enc_csn_id
                                       AND with_arv2.rank = 1
WHERE
    hsp.acct_basecls_ha_c IN (
        1
      , 3
    )
    AND   (
        pe.emer_adm_date IS NOT NULL
        OR    (
            pe.adt_arrival_time IS NOT NULL
            AND   with_arv2.event_time IS NOT NULL
        )
    )

UNION
SELECT /*+ PARALLEL(cr,8) PARALLEL(h,8) PARALLEL(pe,8) */ DISTINCT
    TO_CHAR(TO_NUMBER(pe.pat_enc_csn_id)) AS NativeErVisitID
FROM
    {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_DX_LIST') }} h 
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} pe ON pe.hsp_account_id = h.HSP_ACCOUNT_ID
WHERE
    h.hsp_account_id IS NULL
)

,SQ_ERVISITSICD10DX AS 
(
    SELECT ER_VISIT_ICD10DX_ID as ErVisitsIcd10dxID, Native_Er_Visit_ID as NativeErVisitID  FROM {{ source('helix_analytics_de_proj_stg','STG_CLINICAL_ERVISITS_ICD10DX') }} 
    WHERE DATA_SOURCE_NAME='EPIC' and ETL_DELETE_FLG='N' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='35'
)

,EXPR_ERVISITSICD10DX AS 
(
    SELECT DISTINCT 
    ErVisits_Archieved.NativeErVisitID AS NativeErVisitID_Archived
    ,ErVisits_NotArchieved.ErVisitID AS ErVisitID_NotArchived
    ,SQ_ERVISITSICD10DX_1.ErVisitsIcd10dxID AS ErVisitsIcd10dxID
    ,SQ_ERVISITSICD10DX_1.NativeErVisitID AS NativeErVisitID
 
      FROM SQ_ERVISITSICD10DX SQ_ERVISITSICD10DX_1
     LEFT JOIN (SELECT Er_Visit_ID_SK as ErVisitID, Native_Er_Visit_ID as NativeErVisitID FROM {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} 
				WHERE Native_Er_Visit_ID<>NATIVE_ACCOUNT_NUMBER_ID) ErVisits_Archieved 
	 ON SQ_ERVISITSICD10DX_1.NativeErVisitID = ErVisits_Archieved.NativeErVisitID 
    LEFT JOIN (SELECT Er_Visit_ID_SK as ErVisitID, Native_Er_Visit_ID as NativeErVisitID FROM {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }}
			WHERE Source_System='CLARITY') ErVisits_NotArchieved 
	ON SQ_ERVISITSICD10DX_1.NativeErVisitID = ErVisits_NotArchieved.NativeErVisitID 
    
)

,JOINER1 AS 
(
    SELECT DISTINCT 
    ERVISITS_10DX_SQ_HSP_ACCT_DX_LIST_1.NativeErVisitID AS NativeErVisitID_src
    ,EXPR_ERVISITSICD10DX_1.ErVisitsIcd10dxID AS ErVisitsIcd10dxID
    ,EXPR_ERVISITSICD10DX_1.NativeErVisitID AS NativeErVisitID_trgt
    ,EXPR_ERVISITSICD10DX_1.NativeErVisitID_Archived AS NativeErVisitID_Archived
    ,EXPR_ERVISITSICD10DX_1.ErVisitID_NotArchived AS ErVisitID_NotArchived

    FROM EXPR_ERVISITSICD10DX EXPR_ERVISITSICD10DX_1
    LEFT JOIN ERVISITS_10DX_SQ_HSP_ACCT_DX_LIST ERVISITS_10DX_SQ_HSP_ACCT_DX_LIST_1
    ON EXPR_ERVISITSICD10DX_1.NativeErVisitID = ERVISITS_10DX_SQ_HSP_ACCT_DX_LIST_1.NativeErVisitID
    WHERE ERVISITS_10DX_SQ_HSP_ACCT_DX_LIST_1.NativeErVisitID IS NOT NULL 
)

, /* with_arv AS (
        SELECT 
            pat_ev.pat_enc_csn_id
          , ev.event_dept_id
          , ev.event_id
          , ev.line
          , ev.event_time
          , RANK() OVER(
                PARTITION BY pat_ev.pat_enc_csn_id
                ORDER BY
                    pat_ev.pat_enc_csn_id
                  , line
            ) AS rank
        FROM
            {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_PAT_INFO') }} pat_ev
            INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_EVENT_INFO')}} ev ON pat_ev.event_id = ev.event_id
        WHERE
            event_type = 50 -- 'Patient arrived in ED'
            AND   event_status_c IS NULL -- active records
    ) , with_arv2 AS (
        SELECT
            pat_ev.pat_enc_csn_id
          , ev.event_dept_id
          , ev.event_id
          , ev.line
          , ev.event_time
          , RANK() OVER(
                PARTITION BY pat_ev.pat_enc_csn_id
                ORDER BY
                    pat_ev.pat_enc_csn_id
                  , line
            ) AS rank
        FROM
            ed_iev_pat_info@clrprod pat_ev
            INNER JOIN ed_iev_event_info@clrprod ev ON pat_ev.event_id = ev.event_id
        WHERE
            event_type = 50 -- 'Patient arrived in ED'
            AND   event_status_c IS NULL -- active records
    ),*/
	SQ_HSP_ACCT_DX_LIST AS
(
SELECT /*+ PARALLEL(dxl,8) PARALLEL(hsp,8) PARALLEL(pe,8) PARALLEL(bc,8) PARALLEL(edg,8) PARALLEL(crs,8) PARALLEL(crs2,8) PARALLEL(lu,8) PARALLEL(with_arv,8) */ 
 DISTINCT
    hsp.hsp_account_id
  , dxl.line
  , dxl.dx_id
  , edg.current_icd10_list
  , nvl(nvl(hsp.init_coding_date, coding_datetime), hsp.record_create_date) AS init_coding_date
  , 'N' AS convfromip
  , CASE
            WHEN dxl.line = 1   THEN 'P'
            ELSE 'S'
        END
    AS DIAG_TYPE
  , pe.pat_enc_csn_id
  ,pe.LAST_MODIFIED_DATE
FROM
    {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_DX_LIST') }} dxl
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.hsp_account_id = dxl.hsp_account_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} pe ON pe.hsp_account_id = hsp.hsp_account_id
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_ACCT_BASECLS_HA') }} bc ON hsp.acct_basecls_ha_c = bc.acct_basecls_ha_c
     LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} edg ON edg.dx_id = dxl.dx_id
    LEFT JOIN with_arv ON pe.pat_enc_csn_id = with_arv.pat_enc_csn_id
             AND with_arv.rank = 1
WHERE
    hsp.acct_basecls_ha_c IN (
        3
    )
    AND   (
        pe.emer_adm_date IS NOT NULL
        OR    (
            pe.adt_arrival_time IS NOT NULL
            AND   with_arv.event_time IS NOT NULL
        )
    )
    
UNION ALL
SELECT /*+ PARALLEL(dxl,8) PARALLEL(hsp,8) PARALLEL(pe,8) PARALLEL(bc,8) PARALLEL(edg,8) PARALLEL(ba,8) PARALLEL(crs,8) PARALLEL(crs2,8) PARALLEL(lu,8) PARALLEL(with_arv,8) */ 
 DISTINCT
    hsp.hsp_account_id
  , dxl.line
  , dxl.admit_dx_id
  , edg.current_icd10_list
  , nvl(nvl(hsp.init_coding_date, coding_datetime), hsp.record_create_date)
  , CASE
            WHEN ba.name = 'Inpatient'   THEN 'Y'
            ELSE 'N'
        END
    AS convfromip
  , 'A' AS diagtype
  , pe.pat_enc_csn_id
  ,pe.LAST_MODIFIED_DATE
FROM
    {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_ADMIT_DX') }} dxl
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.hsp_account_id = dxl.hsp_account_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} pe ON pe.hsp_account_id = hsp.hsp_account_id
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_ACCT_BASECLS_HA') }} bc ON hsp.acct_basecls_ha_c = bc.acct_basecls_ha_c
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} edg ON edg.dx_id = dxl.admit_dx_id
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_ACCT_BASECLS_HA') }} ba ON ba.acct_basecls_ha_c = hsp.acct_basecls_ha_c
    LEFT JOIN with_arv2 ON pe.pat_enc_csn_id = with_arv2.pat_enc_csn_id
             AND with_arv2.rank = 1
WHERE
    hsp.acct_basecls_ha_c IN (
        1
      , 3
    )
    AND   (
        pe.emer_adm_date IS NOT NULL
        OR    (
            pe.adt_arrival_time IS NOT NULL
            AND   with_arv2.event_time IS NOT NULL
        )
    )
)

,EXPRSN AS 
(
    SELECT DISTINCT 
    TO_CHAR(TO_NUMBER(SQ_HSP_ACCT_DX_LIST1.HSP_ACCOUNT_ID)) AS NativeAcctNumID
    ,SQ_HSP_ACCT_DX_LIST1.LINE AS Icd10dxPos
    ,TO_CHAR(TO_NUMBER(SQ_HSP_ACCT_DX_LIST1.DX_ID)) AS NativeIcd10dxID
    ,SQ_HSP_ACCT_DX_LIST1.CURRENT_ICD10_LIST AS Icd10DxCode
    ,SQ_HSP_ACCT_DX_LIST1.DIAG_TYPE AS NativeDiagnosisTypeID
    ,SQ_HSP_ACCT_DX_LIST1.ConvFromIP AS ConvFromIP 
    ,SQ_HSP_ACCT_DX_LIST1.INIT_CODING_DATE AS SourceDate
    ,TO_CHAR(TO_NUMBER(SQ_HSP_ACCT_DX_LIST1.PAT_ENC_CSN_ID)) AS NativeEncounterID
    ,LookupDiagnosisType1.DIAGNOSIS_TYPE_ID AS DiagnosisTypeID
	,SQ_HSP_ACCT_DX_LIST1.LAST_MODIFIED_DATE
    FROM SQ_HSP_ACCT_DX_LIST SQ_HSP_ACCT_DX_LIST1
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DIAGNOSIS_TYPE') }} LookupDiagnosisType1 ON SQ_HSP_ACCT_DX_LIST1.DIAG_TYPE = LookupDiagnosisType1.NATIVE_DIAGNOSIS_TYPE_ID
)

,EXPRSN2 AS 
(
    SELECT DISTINCT 
    ErVisitsIcd10dx1.ER_VISIT_ICD10DX_ID AS lkp_ErVisitsIcd10dxID
    ,ErVisits1.Er_Visit_ID_SK AS lkp_ErVisitID
    ,ErVisitsIcd10dx1.Update_Key AS lkp_UpdateKey
    ,ErVisitsIcd10dx1.ETL_DELETE_FLG AS trgt_EDW_DELETE_FLG
    ,ErVisitsIcd10dx1.ETL_DELETE_DTTM AS trgt_EDW_DELETE_DTTM
    ,EXPRSN1.NativeEncounterID AS NativeEncounterID
    ,EXPRSN1.Icd10dxPos AS Icd10dxPos
    ,EXPRSN1.NativeIcd10dxID AS NativeIcd10dxID
    ,EXPRSN1.Icd10DxCode AS Icd10DxCode
    ,LookupICD10DX1.ICD10DX_ID AS Icd10dxID
    ,EXPRSN1.DiagnosisTypeID AS DiagnosisTypeID
    ,EXPRSN1.NativeDiagnosisTypeID AS NativeDiagnosisTypeID
    ,EXPRSN1.ConvFromIP AS ConvFromIP
    ,EXPRSN1.SourceDate AS SourceDate 
    ,EXPRSN1.NativeAcctNumID AS NativeAcctNumID
    ,'35' AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
	,EXPRSN1.LAST_MODIFIED_DATE

    FROM EXPRSN EXPRSN1 
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_stg','STG_CLINICAL_ERVISITS_ICD10DX')}}  WHERE DATA_SOURCE_NAME='EPIC' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='35') ErVisitsIcd10dx1 
    ON EXPRSN1.NativeEncounterID = ErVisitsIcd10dx1.Native_Er_Visit_ID
    AND EXPRSN1.DiagnosisTypeID = ErVisitsIcd10dx1.Diagnosis_Type_ID
    AND EXPRSN1.Icd10dxPos = ErVisitsIcd10dx1.ICD10DX_POS
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} WHERE Source_System='CLARITY') ErVisits1 ON EXPRSN1.NativeEncounterID = ErVisits1.Native_Er_Visit_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ICD10DX') }} LookupICD10DX1 ON EXPRSN1.Icd10DxCode = LookupICD10DX1.ICD10DX_CODE_DECIMAL 
    --WHERE ErVisits1.ErVisitID = 4869970
)

,JOINER2 AS 
(
    SELECT DISTINCT 
    EXPRSN2_1.lkp_ErVisitsIcd10dxID AS lkp_ErVisitsIcd10dxID
    ,EXPRSN2_1.lkp_ErVisitID AS lkp_ErVisitID
    ,EXPRSN2_1.lkp_UpdateKey AS lkp_UpdateKey
    ,EXPRSN2_1.trgt_EDW_DELETE_FLG AS trgt_EDW_DELETE_FLG
    ,EXPRSN2_1.trgt_EDW_DELETE_DTTM AS trgt_EDW_DELETE_DTTM
    ,EXPRSN2_1.NativeEncounterID AS NativeEncounterID
    ,EXPRSN2_1.Icd10dxPos AS Icd10dxPos
    ,EXPRSN2_1.NativeIcd10dxID AS NativeIcd10dxID
    ,EXPRSN2_1.Icd10DxCode AS Icd10DxCode
    ,EXPRSN2_1.Icd10dxID AS Icd10dxID
    ,EXPRSN2_1.DiagnosisTypeID AS DiagnosisTypeID
    ,EXPRSN2_1.NativeDiagnosisTypeID AS NativeDiagnosisTypeID
    ,EXPRSN2_1.ConvFromIP AS ConvFromIP
    ,EXPRSN2_1.SourceDate AS SourceDate 
    ,EXPRSN2_1.NativeAcctNumID AS NativeAcctNumID
    ,EXPRSN2_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,JOINER1_1.ErVisitsIcd10dxID AS ErVisitsIcd10dxID_del
    ,JOINER1_1.NativeErVisitID_Archived AS NativeErVisitID_Archived
    ,JOINER1_1.ErVisitID_NotArchived AS ErVisitID_NotArchived
-- IIF(isnull(ErVisitIcd10dxID_del)=FALSE and isnull(lkp_ErVisitsIcd10dxID)=TRUE,'Y',
-- IIF(isnull(NativeErVisitID_Archived)=FALSE and isnull(ErVisitID_NotArchived)=TRUE,'Y','N'))

 ,    CASE WHEN JOINER1_1.ErVisitsIcd10dxID IS NOT NULL AND EXPRSN2_1.lkp_ErVisitsIcd10dxID IS NULL THEN 'Y'
         WHEN JOINER1_1.NativeErVisitID_Archived IS NOT NULL AND JOINER1_1.ErVisitID_NotArchived IS NULL THEN 'Y'
         ELSE 'N' END AS EDW_DELETE_FLG
		 ,EXPRSN2_1.LAST_MODIFIED_DATE

    -- IIF(v_EDW_DELETE_FLG='Y' and isnull(trgt_EDW_DELETE_DTTM)=TRUE,SYSDATE,
    -- IIF(v_EDW_DELETE_FLG='Y' and isnull(trgt_EDW_DELETE_DTTM)=FALSE,trgt_EDW_DELETE_DTTM,NULL))
    
    FROM EXPRSN2 EXPRSN2_1
    FULL JOIN JOINER1 JOINER1_1 ON EXPRSN2_1.lkp_ErVisitsIcd10dxID = JOINER1_1.ErVisitsIcd10dxID
)

,EXPRSN3 AS 
(
    SELECT distinct
    JOINER2_1.lkp_ErVisitsIcd10dxID AS lkp_ErVisitsIcd10dxID
    ,JOINER2_1.lkp_ErVisitID AS lkp_ErVisitID
    ,JOINER2_1.lkp_UpdateKey AS lkp_UpdateKey
    ,JOINER2_1.trgt_EDW_DELETE_FLG AS trgt_EDW_DELETE_FLG
    ,JOINER2_1.trgt_EDW_DELETE_DTTM AS trgt_EDW_DELETE_DTTM
    ,JOINER2_1.NativeEncounterID AS NativeEncounterID
    ,JOINER2_1.Icd10dxPos AS Icd10dxPos
    ,JOINER2_1.NativeIcd10dxID AS NativeIcd10dxID
    ,JOINER2_1.Icd10DxCode AS Icd10DxCode
    ,JOINER2_1.Icd10dxID AS Icd10dxID
    ,JOINER2_1.DiagnosisTypeID AS DiagnosisTypeID
    ,JOINER2_1.NativeDiagnosisTypeID AS NativeDiagnosisTypeID
    ,JOINER2_1.ConvFromIP AS ConvFromIP
    ,JOINER2_1.SourceDate AS SourceDate 
    ,JOINER2_1.NativeAcctNumID AS NativeAcctNumID
    ,JOINER2_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,JOINER2_1.ErVisitsIcd10dxID_del AS ErVisitsIcd10dxID_del
    ,JOINER2_1.NativeErVisitID_Archived AS NativeErVisitID_Archived
    ,JOINER2_1.ErVisitID_NotArchived AS ErVisitID_NotArchived
    ,JOINER2_1.EDW_DELETE_FLG AS EDW_DELETE_FLG

--     IIF(v_EDW_DELETE_FLG='Y' and isnull(trgt_EDW_DELETE_DTTM)=TRUE,SYSDATE,
-- IIF(v_EDW_DELETE_FLG='Y' and isnull(trgt_EDW_DELETE_DTTM)=FALSE,trgt_EDW_DELETE_DTTM,NULL))

    ,CASE WHEN JOINER2_1.EDW_DELETE_FLG='Y' AND JOINER2_1.trgt_EDW_DELETE_DTTM IS NULL THEN CURRENT_DATE() 
           WHEN JOINER2_1.EDW_DELETE_FLG='Y' AND JOINER2_1.trgt_EDW_DELETE_DTTM IS NOT NULL THEN JOINER2_1.trgt_EDW_DELETE_DTTM
            ELSE NULL END AS EDW_DELETE_DTTM 
    ,LookupChargeLineBillSystem1.BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
	,JOINER2_1.LAST_MODIFIED_DATE


    FROM JOINER2 JOINER2_1
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CHARGE_BILLING_SYSTEM') }} LookupChargeLineBillSystem1 
	ON JOINER2_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID = LookupChargeLineBillSystem1.NATIVE_BILLING_SYSTEM_ID 
)

,FINAL_ERVISIT_10DX AS 
(
    SELECT DISTINCT 
    EXPRSN3_1.lkp_ErVisitID AS ErVisitID
    ,EXPRSN3_1.Icd10dxPos AS Icd10dxPos
    ,EXPRSN3_1.NativeEncounterID AS NativeErVisitID
    ,EXPRSN3_1.Icd10dxID AS Icd10dxID
    ,EXPRSN3_1.NativeIcd10dxID AS NativeIcd10dxID
    ,EXPRSN3_1.Icd10dxCode AS Icd10dxCode
    ,EXPRSN3_1.DiagnosisTypeID AS DiagnosisTypeID
    ,EXPRSN3_1.SourceDate AS SourceDate
    ,EXPRSN3_1.ConvFromIP AS ConvertedFromInpatients
    ,EXPRSN3_1.NativeDiagnosisTypeID AS NativeDiagnosisTypeID
    ,'EPIC' AS SourceSystem
    ,EXPRSN3_1.NativeAcctNumID AS NativeAcctNumID
    ,EXPRSN3_1.EDW_DELETE_FLG AS ETL_DELETE_FLG
    ,NULL AS ETL_DELETE_DTTM
    ,EXPRSN3_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,EXPRSN3_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,NULL AS NATIVE_TRANSACTION_ID
	,MD5(RTRIM(EXPRSN3_1.lkp_ErVisitID || '~' ||EXPRSN3_1.NativeEncounterID || '~' || EXPRSN3_1.Icd10dxPos || '~' || EXPRSN3_1.NativeIcd10dxID || '~' ||
    EXPRSN3_1.Icd10dxCode || '~' || EXPRSN3_1.Icd10dxID || '~' || EXPRSN3_1.DiagnosisTypeID || '~' || EXPRSN3_1.NativeDiagnosisTypeID || '~' || EXPRSN3_1.ConvFromIP || '~' ||    
    EXPRSN3_1.NativeAcctNumID || '~' || EXPRSN3_1.EDW_DELETE_FLG || '~' || EXPRSN3_1.EDW_DELETE_DTTM,'~')) AS UPDATEKEY
	,LAST_MODIFIED_DATE
    FROM EXPRSN3 EXPRSN3_1 

)
SELECT 'ER_VISITS' as ENCOUNTER_TYPE,
	HELIX_DB_STG_DEV.STG_CLINICAL.SEQ_ICD10DXID.NEXTVAL AS ER_VISIT_ICD10DX_ID,
    ErVisitID as ER_VISIT_ID ,
    Icd10dxPos as ICD10DX_POS ,
    NativeErVisitID as NATIVE_ER_VISIT_ID ,
    Icd10dxCode as ICD10DX_CODE ,
    Icd10dxID as ICD10DX_ID ,
    NativeIcd10dxID as NATIVE_ICD10DX_ID ,
    DiagnosisTypeID as DIAGNOSIS_TYPE_ID ,
    DiagnosisTypeID as NATIVE_DIAGNOSIS_TYPE_ID ,
    --null as BPOA ,
    SourceDate as SOURCE_DATE ,
	ConvertedFromInpatients as Converted_From_Inpatients,
	UPDATEKEY  AS UPDATE_KEY,	
    NativeAcctNumID as NATIVE_ACCT_NUM_ID ,
    ETL_DELETE_FLG ,
    ETL_DELETE_DTTM ,
    CHARGE_LINE_BILLING_SYSTEM_ID ,
    NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
    NATIVE_TRANSACTION_ID ,
	'EPIC' AS DATA_SOURCE_NAME,
	LAST_MODIFIED_DATE,
    '' as DIAGNOSIS_SOURCE,
    
	{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
	FROM FINAL_ERVISIT_10DX 
	
{% if is_incremental() %}
    WHERE FINAL_ERVISIT_10DX.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLINICAL_ERVISITS_ICD10DX.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	

