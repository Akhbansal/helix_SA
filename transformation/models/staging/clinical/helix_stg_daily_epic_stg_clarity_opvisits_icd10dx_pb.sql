--Model to load incremental data to STG_CLINICAL_OPVISITS_ICD10DX_PB
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_OPVISITS_ICD10DX_PB',
    unique_key=['ICD10DX_POS','NATIVE_OP_VISIT_ID','DIAGNOSIS_TYPE_ID','ICD10DX_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_PAT_ENC'),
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
WITH PENC_PB AS 
(
    SELECT    
DISTINCT
    TO_CHAR(TO_NUMBER(penc.pat_enc_csn_id)) AS NativeOpvisitID
FROM
    {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} penc
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_ARPB_TRANSACTIONS') }} pbtx ON penc.pat_enc_csn_id = pbtx.pat_enc_csn_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat ON penc.pat_id = pat.pat_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list ON pbtx.primary_dx_id = icd10list.dx_id
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_APPT_STATUS') }} ap ON ap.appt_status_c = penc.appt_status_c
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} dx ON pbtx.primary_dx_id = dx.dx_id
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.hsp_account_id = penc.hsp_account_id
    --LEFT JOIN hsp_acct_last_update@clrprod lu ON lu.hsp_account_id = hsp.hsp_account_id
WHERE
    pbtx.primary_dx_id IS NOT NULL
    AND   nvl(penc.checkin_time, penc.appt_time) IS NOT NULL
  
),
PB_10DX AS 
(
    SELECT DISTINCT OPVISITSICD10DX.Op_Visit_Icd10dx_ID AS OpVisitIcd10dxID
    ,OPVISITSICD10DX.Icd10dx_Pos AS Icd10dxPos
    ,OPVISITSICD10DX.Native_Op_Visit_ID AS NativeOpVisitID
    FROM {{ source('helix_analytics_de_proj_stg','STG_CLINICAL_OPVISITS_ICD10DX') }}  OPVISITSICD10DX
    WHERE ETL_DELETE_FLG='N' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='8'
),
PB_JOINER_1 AS 
(
    SELECT DISTINCT PB_10DX1.OpVisitIcd10dxID
    ,PB_10DX1.Icd10dxPos
    FROM PENC_PB PENC_PB1
    INNER JOIN PB_10DX PB_10DX1
    ON PENC_PB1.NativeOpvisitID = PB_10DX1.NativeOpVisitID
),
PB_PENC_PAT AS 
(
    SELECT 
DISTINCT
    pat.pat_mrn_id AS pat_mrn_id
  , pat.pat_id AS pat_id
  , nvl2(PENC.CHECKIN_TIME,PENC.APPT_TIME, PENC.CONTACT_DATE) AS checkin_time
  , 1 AS icd10dxpos
  , penc.pat_enc_csn_id AS pat_enc_csn_id
  , pbtx.tx_id AS tx_id
  , CAST(pbtx.tx_id AS VARCHAR2(30) )
    || '-'
    || '1' AS tx_id_icd10dxpos
  , pbtx.primary_dx_id AS dx_id
  , icd10list.code AS code
  , icd10list.line
  , pbtx.update_date AS update_date
  , pbtx.billing_prov_id AS billing_prov_id
  , hsp.hsp_account_id
  , CASE WHEN pbtx.void_date IS NOT NULL THEN 'DELETE'
            ELSE NULL
        END
    AS deleterow
	,penc.LAST_MODIFIED_DATE
FROM
    {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} penc
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_ARPB_TRANSACTIONS') }} pbtx ON penc.pat_enc_csn_id = pbtx.pat_enc_csn_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat ON penc.pat_id = pat.pat_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list ON pbtx.primary_dx_id = icd10list.dx_id
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_APPT_STATUS') }} ap ON ap.appt_status_c = penc.appt_status_c
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} dx ON pbtx.primary_dx_id = dx.dx_id
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.hsp_account_id = penc.hsp_account_id
    
WHERE
    pbtx.primary_dx_id IS NOT NULL
	
UNION ALL
SELECT    
DISTINCT
    pat.pat_mrn_id AS pat_mrn_id
  , pat.pat_id AS pat_id
  , nvl2(PENC.CHECKIN_TIME,PENC.APPT_TIME, PENC.CONTACT_DATE) AS checkin_time
  , 2 AS icd10dxpos
  , penc.pat_enc_csn_id AS pat_enc_csn_id
  , pbtx.tx_id AS tx_id
  , CAST(pbtx.tx_id AS VARCHAR2(30) )
    || '-'
    || '2' AS tx_id_icd10dxpos
  , pbtx.dx_two_id AS dx_id
  , icd10list1.code AS code  --Kiran A 03/07/2023
  , icd10list2.line          --Kiran A 03/07/2023
  , pbtx.update_date AS update_date
  , pbtx.billing_prov_id AS billing_prov_id
  , hsp.hsp_account_id
  , CASE WHEN pbtx.void_date IS NOT NULL THEN 'DELETE'
            ELSE NULL
        END
    AS deleterow
	,penc.LAST_MODIFIED_DATE
FROM
    {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} penc
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_ARPB_TRANSACTIONS') }} pbtx ON penc.pat_enc_csn_id = pbtx.pat_enc_csn_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat ON penc.pat_id = pat.pat_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list1 ON pbtx.dx_two_id = icd10list1.dx_id --Kiran A 03/07/2023
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_APPT_STATUS') }} ap ON ap.appt_status_c = penc.appt_status_c
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list2 ON pbtx.dx_two_id = icd10list2.dx_id    --Kiran A 03/07/2023
    LEFT JOIN  {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.hsp_account_id = penc.hsp_account_id
WHERE
    pbtx.dx_two_id IS NOT NULL
	
	
UNION ALL
SELECT 
DISTINCT
    pat.pat_mrn_id AS pat_mrn_id
  , pat.pat_id AS pat_id
  , nvl2(PENC.CHECKIN_TIME,PENC.APPT_TIME, PENC.CONTACT_DATE) AS checkin_time
  , 3 AS icd10dxpos
  , penc.pat_enc_csn_id AS pat_enc_csn_id
  , pbtx.tx_id AS tx_id
  , CAST(pbtx.tx_id AS VARCHAR2(30) )
    || '-'
    || '3' AS tx_id_icd10dxpos
  , pbtx.dx_three_id AS dx_id
  , icd10list3.code AS code     --Kiran A 03/07/2023
  , icd10list4.line                    --Kiran A 03/07/2023
  , pbtx.update_date AS update_date
  , pbtx.billing_prov_id AS billing_prov_id
  , hsp.hsp_account_id
  , CASE WHEN pbtx.void_date IS NOT NULL THEN 'DELETE'
            ELSE NULL
        END
    AS deleterow
	,penc.LAST_MODIFIED_DATE
FROM
    {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} penc
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_ARPB_TRANSACTIONS') }} pbtx ON penc.pat_enc_csn_id = pbtx.pat_enc_csn_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat ON penc.pat_id = pat.pat_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list3 ON pbtx.dx_three_id = icd10list3.dx_id   --Kiran A 03/07/2023
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_APPT_STATUS') }} ap ON ap.appt_status_c = penc.appt_status_c
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list4 ON pbtx.dx_three_id = icd10list4.dx_id     --Kiran A 03/07/2023
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.hsp_account_id = penc.hsp_account_id
WHERE
    pbtx.dx_three_id IS NOT NULL
	
UNION ALL
SELECT /*+ PARALLEL(penc,8) PARALLEL(pbtx,8) PARALLEL(pat,8) PARALLEL(icd10list,8) PARALLEL(ap,8) PARALLEL(dx,8) PARALLEL(hsp,8) PARALLEL(lu,8) */ 
DISTINCT
    pat.pat_mrn_id AS pat_mrn_id
  , pat.pat_id AS pat_id
  , nvl2(PENC.CHECKIN_TIME,PENC.APPT_TIME, PENC.CONTACT_DATE) AS checkin_time
  , 4 AS icd10dxpos
  , penc.pat_enc_csn_id AS pat_enc_csn_id
  , pbtx.tx_id AS tx_id
  , CAST(pbtx.tx_id AS VARCHAR2(30) )
    || '-'
    || '4' AS tx_id_icd10dxpos
  , pbtx.dx_four_id AS dx_id
  , icd10list5.code AS code  --Kiran A 03/07/2023
  , icd10list6.line                        --Kiran A 03/07/2023
  , pbtx.update_date AS update_date
  , pbtx.billing_prov_id AS billing_prov_id
  , hsp.hsp_account_id
  , CASE WHEN pbtx.void_date IS NOT NULL THEN 'DELETE'
            ELSE NULL
        END
    AS deleterow
	,penc.LAST_MODIFIED_DATE
FROM
    {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} penc
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_ARPB_TRANSACTIONS') }} pbtx ON penc.pat_enc_csn_id = pbtx.pat_enc_csn_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat ON penc.pat_id = pat.pat_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list5 ON pbtx.dx_four_id = icd10list5.dx_id   --Kiran A 03/07/2023
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_APPT_STATUS') }} ap ON ap.appt_status_c = penc.appt_status_c
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} dx ON pbtx.dx_four_id = dx.dx_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list6 ON pbtx.dx_four_id = icd10list6.dx_id    --Kiran A 03/07/2023
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.hsp_account_id = penc.hsp_account_id
    
WHERE
    pbtx.dx_four_id IS NOT NULL

	
UNION ALL
SELECT /*+ PARALLEL(penc,8) PARALLEL(pbtx,8) PARALLEL(pat,8) PARALLEL(icd10list,8) PARALLEL(ap,8) PARALLEL(dx,8) PARALLEL(hsp,8) PARALLEL(lu,8) */ 
DISTINCT
    pat.pat_mrn_id AS pat_mrn_id
  , pat.pat_id AS pat_id
  , nvl2(PENC.CHECKIN_TIME,PENC.APPT_TIME, PENC.CONTACT_DATE) AS checkin_time
  , 5 AS icd10dxpos
  , penc.pat_enc_csn_id AS pat_enc_csn_id
  , pbtx.tx_id AS tx_id
  , CAST(pbtx.tx_id AS VARCHAR2(30) )
    || '-'
    || '5' AS tx_id_icd10dxpos
  , pbtx.dx_five_id AS dx_id
  , icd10list7.code AS code   --Kiran A 03/07/2023
  , icd10list8.line                         --Kiran A 03/07/2023
  , pbtx.update_date AS update_date
  , pbtx.billing_prov_id AS billing_prov_id
  , hsp.hsp_account_id
  , CASE WHEN pbtx.void_date IS NOT NULL THEN 'DELETE'
            ELSE NULL
        END
    AS deleterow
	,penc.LAST_MODIFIED_DATE
FROM
    {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} penc
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_ARPB_TRANSACTIONS') }} pbtx ON penc.pat_enc_csn_id = pbtx.pat_enc_csn_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat ON penc.pat_id = pat.pat_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list7 ON pbtx.dx_five_id = icd10list7.dx_id   --Kiran A 03/07/2023
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_APPT_STATUS') }} ap ON ap.appt_status_c = penc.appt_status_c
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list8 ON pbtx.dx_five_id = icd10list8.dx_id   --Kiran A 03/07/2023
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.hsp_account_id = penc.hsp_account_id
    
WHERE
    pbtx.dx_five_id IS NOT NULL
	
UNION ALL
SELECT 
DISTINCT
    pat.pat_mrn_id AS pat_mrn_id
  , pat.pat_id AS pat_id
  , nvl2(PENC.CHECKIN_TIME,PENC.APPT_TIME, PENC.CONTACT_DATE) AS checkin_time
  , 6 AS icd10dxpos
  , penc.pat_enc_csn_id AS pat_enc_csn_id
  , pbtx.tx_id AS tx_id
  , CAST(pbtx.tx_id AS VARCHAR2(30) )
    || '-'
    || '6' AS tx_id_icd10dxpos
  , pbtx.dx_six_id AS dx_id
  , icd10list9.code AS code   --Kiran A 03/07/2023
  , icd10list10.line                      --Kiran A 03/07/2023
  , pbtx.update_date AS update_date
  , pbtx.billing_prov_id AS billing_prov_id
  , hsp.hsp_account_id
  , CASE WHEN pbtx.void_date IS NOT NULL THEN 'DELETE'
            ELSE NULL
        END
    AS deleterow
	,penc.LAST_MODIFIED_DATE
FROM
   {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} penc
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_ARPB_TRANSACTIONS') }} pbtx ON penc.pat_enc_csn_id = pbtx.pat_enc_csn_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat ON penc.pat_id = pat.pat_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list9 ON pbtx.dx_six_id = icd10list9.dx_id   --Kiran A 03/07/2023
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_APPT_STATUS') }} ap ON ap.appt_status_c = penc.appt_status_c
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list10 ON pbtx.dx_six_id = icd10list10.dx_id   --Kiran A 03/07/2023
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.hsp_account_id = penc.hsp_account_id
    
WHERE
    pbtx.dx_six_id IS NOT NULL
	
),
PB_EXP1 AS 
(
SELECT DISTINCT 
PB_PENC_PAT1.PAT_MRN_ID AS MRN 
,PB_PENC_PAT1.ICD10DXPOS AS ICD10DXPOS
,PB_PENC_PAT1.LINE AS ICD10DXLINE
,LTRIM(RTRIM(PB_PENC_PAT1.tx_id_icd10dxpos)) AS NATIVETRANSDXID

,PB_PENC_PAT1.CODE AS ICD10DXCODE

,PB_PENC_PAT1.UPDATE_DATE AS SOURCEDATE
,LTRIM(RTRIM(PB_PENC_PAT1.BILLING_PROV_ID)) AS  NATIVEPROVIDERID
,PB_PENC_PAT1.DELETEROW AS DELETEROW
,TO_CHAR(PB_PENC_PAT1.DX_ID) AS NATIVEICD10DXID
,TO_CHAR(PB_PENC_PAT1.PAT_ENC_CSN_ID) AS NATIVEOPVISITID
,TO_CHAR(TO_NUMBER(PB_PENC_PAT1.TX_ID)) AS NATIVETRANSACTIONID
,TO_CHAR(TO_NUMBER(PB_PENC_PAT1.HSP_ACCOUNT_ID)) AS NATIVEACCTNUMID
,'8' AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
,LAST_MODIFIED_DATE
 FROM PB_PENC_PAT PB_PENC_PAT1   
),
FETCH_PB_MRN AS 
(
        SELECT DISTINCT 
        	CASE WHEN MergeMRN1.New_MRN IS NOT NULL THEN LTRIM(RTRIM(MergeMRN1.New_MRN)) 
        	     ELSE LTRIM(RTRIM(PB_EXP1_1.MRN)) END AS LKP_MRN_ID
        	     
        FROM PB_EXP1 PB_EXP1_1
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_MERGE_MRN') }} MergeMRN1 ON PB_EXP1_1.MRN = MergeMRN1.Old_MRN 
        
),
FETCH_PB_MAPPLET AS 
(
        SELECT DISTINCT 
        Patients1.NATIVE_PATIENT_ID AS PatientID
        ,Patients1.date_of_birth AS DOB
        ,Patients1.MRN AS MRN 
        FROM FETCH_PB_MRN FETCH_MRN1
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT') }} Patients1 ON FETCH_MRN1.LKP_MRN_ID = Patients1.MRN
),
PB_EXP2 AS
(
    SELECT DISTINCT 
    OpVisitsIcd10dx1.OpVisitIcd10DxID AS lkp_OpVisitIcd10dxID
    ,OpVisitsIcd10dx1.UPDATEKEY AS lkp_UpdateKey
    ,OpVisits1.OP_VISIT_ID_SK AS OPVISITID
    ,FETCH_PB_MAPPLET1.PatientID as PATIENTID
    ,FETCH_PB_MAPPLET1.MRN as MRN 
    ,NULL AS SEEN
    ,PB_EXP1_1.ICD10DXPOS AS ICD10DXPOS
    ,PB_EXP1_1.ICD10DXLINE AS ICD10DXLINE
    ,PB_EXP1_1.NATIVEOPVISITID AS NATIVEOPVISITID
    ,PB_EXP1_1.NATIVETRANSACTIONID AS NATIVETRANSACTIONID
    ,PB_EXP1_1.NATIVETRANSDXID AS  NATIVETRANSDXID
    ,LookupICD10DX1.ICD10DX_ID AS ICD10DXID
    ,PB_EXP1_1.NATIVEICD10DXID AS NATIVEICD10DXID
    ,PB_EXP1_1.ICD10DXCODE AS ICD10DXCODE
    ,NULL AS DIAGNOSISTYPEID
    ,PB_EXP1_1.SOURCEDATE AS SOURCEDATE
    ,NULL AS ACCTNUMID
    ,PB_EXP1_1.NATIVEACCTNUMID AS NATIVEACCTNUMID
    ,NULL AS NATIVEDIAGNOSISTYPEID
    ,XWalkProvidersEpic1.XWALK_PROVIDERS_EPIC_ID AS PROVIDERID
    ,PB_EXP1_1.NATIVEPROVIDERid AS NATIVEPROVIDERNUM
    
    ,LookupChargeLineBillSystem1.BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,PB_EXP1_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,OpVisitsIcd10dx1.ETL_DELETE_FLG AS lkp_EDW_DELETE_FLG
    ,OpVisitsIcd10dx1.ETL_DELETE_DTTM AS lkp_EDW_DELETE_DTTM
    ,PB_EXP1_1.DELETEROW AS DELETEROW
	,PB_EXP1_1.LAST_MODIFIED_DATE
    FROM PB_EXP1 PB_EXP1_1
    LEFT JOIN (SELECT DISTINCT 
        Op_Visit_Icd10dx_ID as OpVisitIcd10DxID,
        Update_Key as UpdateKey, 
        ETL_DELETE_FLG as ETL_DELETE_FLG,
        ETL_DELETE_DTTM as ETL_DELETE_DTTM,
        Native_Trans_Dx_ID as NativeTransDxID, 
        Icd10Dx_Line as Icd10DxLine 
        FROM {{ source('helix_analytics_de_proj_stg','STG_CLINICAL_OPVISITS_ICD10DX') }}
        WHERE Source_System='EPIC' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='8') OpVisitsIcd10dx1
    ON PB_EXP1_1.NATIVETRANSDXID = OpVisitsIcd10dx1.NativeTransDxID AND PB_EXP1_1.Icd10DxLine = OpVisitsIcd10dx1.Icd10DxLine
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','FACT_OUTPATIENT_ENCOUNTER') }} OpVisits1 ON PB_EXP1_1.NativeOpVisitID = OpVisits1.Native_Op_Visit_ID 
    LEFT JOIN FETCH_PB_MAPPLET FETCH_PB_MAPPLET1 ON PB_EXP1_1.MRN = FETCH_PB_MAPPLET1.MRN
    
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ICD10DX') }} LookupICD10DX1 ON PB_EXP1_1.Icd10dxCode  = LookupICD10DX1.ICD10DX_CODE_DECIMAL 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }} XWalkProvidersEpic1 ON PB_EXP1_1.NativeProviderId = XWalkProvidersEpic1.Native_Provider_Id 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CHARGE_BILLING_SYSTEM') }} LookupChargeLineBillSystem1 ON 
	PB_EXP1_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID = LookupChargeLineBillSystem1.NATIVE_BILLING_SYSTEM_ID
),
PB_JOINER_2 AS 
(
 SELECT DISTINCT 
    PB_EXP2_1.lkp_OpVisitIcd10dxID AS OpVisitIcd10dxID
    ,PB_EXP2_1.lkp_UPDATEKEY AS UpdateKey

    ,PB_EXP2_1.OPVISITID AS OPVISITID
    ,PB_EXP2_1.PatientID as PATIENTID
    ,PB_EXP2_1.MRN as MRN 
    ,PB_EXP2_1.SEEN AS SEEN
    ,PB_EXP2_1.ICD10DXPOS AS ICD10DXPOS
    ,PB_EXP2_1.ICD10DXLINE AS ICD10DXLINE
    ,PB_EXP2_1.NATIVEOPVISITID AS NATIVEOPVISITID
    ,PB_EXP2_1.NATIVETRANSACTIONID AS NATIVETRANSACTIONID
    ,PB_EXP2_1.NATIVETRANSDXID AS  NATIVETRANSDXID
    ,PB_EXP2_1.ICD10DXID AS ICD10DXID
    ,PB_EXP2_1.NATIVEICD10DXID AS NATIVEICD10DXID
    ,PB_EXP2_1.ICD10DXCODE AS ICD10DXCODE
    ,PB_EXP2_1.DIAGNOSISTYPEID AS DIAGNOSISTYPEID
    ,PB_EXP2_1.SOURCEDATE AS SOURCEDATE
    ,PB_EXP2_1.ACCTNUMID AS ACCTNUMID
    ,PB_EXP2_1.NATIVEACCTNUMID AS NATIVEACCTNUMID
    ,PB_EXP2_1.NATIVEDIAGNOSISTYPEID AS NATIVEDIAGNOSISTYPEID
    ,PB_EXP2_1.PROVIDERID AS PROVIDERID
    ,PB_EXP2_1.NATIVEPROVIDERNUM AS NATIVEPROVIDERNUM

    ,PB_EXP2_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,PB_EXP2_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,PB_EXP2_1.lkp_EDW_DELETE_FLG AS lkp_ETL_DELETE_FLG
    ,PB_EXP2_1.lkp_EDW_DELETE_DTTM AS lkp_ETL_DELETE_DTTM
    ,PB_EXP2_1.DELETEROW AS DELETEROW
    ,PB_JOINER_1_1.OPVISITICD10DXID AS OpVisitIcd10dxID_del
    ,PB_JOINER_1_1.ICD10DXPOS AS Icd10dxPos_del
--     ,IIF(isnull(in_OpVisitIcd10dxID_del)=FALSE and isnull(lkp_OpVisitIcd10dxID)=TRUE,'Y',
-- IIF(isnull(DELETE_RECORD)=FALSE,'Y','N'))
    ,CASE WHEN PB_JOINER_1_1.OPVISITICD10DXID  IS NOT NULL AND PB_EXP2_1.lkp_OpVisitIcd10dxID IS NULL THEN 'Y' 
        WHEN PB_EXP2_1.DELETEROW IS NOT NULL THEN 'Y'
        ELSE 'N' END EDW_DELETE_FLG 
	,PB_EXP2_1.LAST_MODIFIED_DATE
FROM PB_EXP2 PB_EXP2_1 
INNER JOIN PB_JOINER_1 PB_JOINER_1_1 
ON PB_EXP2_1.lkp_OpVisitIcd10dxID = PB_JOINER_1_1.OPVISITICD10DXID
),
FINAL_PB AS (
SELECT DISTINCT 
    PB_JOINER_2_1.OPVISITID AS OPVISITID
    ,PB_JOINER_2_1.PatientID as PATIENTID
    ,PB_JOINER_2_1.MRN as MRN 
    ,PB_JOINER_2_1.SEEN AS SEEN
    ,PB_JOINER_2_1.ICD10DXPOS AS ICD10DXPOS
    ,PB_JOINER_2_1.ICD10DXLINE AS ICD10DXLINE
    ,PB_JOINER_2_1.NATIVEOPVISITID AS NATIVEOPVISITID
    ,PB_JOINER_2_1.NATIVETRANSACTIONID AS NATIVETRANSACTIONID
    ,PB_JOINER_2_1.NATIVETRANSDXID AS  NATIVETRANSDXID
    ,PB_JOINER_2_1.ICD10DXID AS ICD10DXID
    ,PB_JOINER_2_1.NATIVEICD10DXID AS NATIVEICD10DXID
    ,PB_JOINER_2_1.ICD10DXCODE AS ICD10DXCODE
    ,PB_JOINER_2_1.DIAGNOSISTYPEID AS DIAGNOSISTYPEID
    ,PB_JOINER_2_1.SOURCEDATE AS SOURCEDATE
    ,PB_JOINER_2_1.ACCTNUMID AS ACCTNUMID
    ,PB_JOINER_2_1.NATIVEACCTNUMID AS NATIVEACCTNUMID
    ,PB_JOINER_2_1.NATIVEDIAGNOSISTYPEID AS NATIVEDIAGNOSISTYPEID
    ,PB_JOINER_2_1.PROVIDERID AS PROVIDERID
    ,PB_JOINER_2_1.NATIVEPROVIDERNUM AS NATIVEPROVIDERNUM
    ,NULL AS UPDATEJOBDATE
    ,NULL AS SOURCESYSTEM
    /* ,'SESSIONSTARTTIME' AS CREATEDATETIME
    ,'SESSIONSTARTTIME' AS UPDATEDATETIME
    ,NULL AS CREATEJOBID
    ,NULL AS UPDATEJOBID
    ,'INFORMATICA' AS ETLPROCESS */
    ,MD5(RTRIM(PB_JOINER_2_1.OPVISITICD10DXID || '~' ||PB_JOINER_2_1.OPVISITID || '~' ||PB_JOINER_2_1.ICD10DXPOS || '~' ||PB_JOINER_2_1.ICD10DXID || '~' ||PB_JOINER_2_1.ICD10DXCODE || '~' ||PB_JOINER_2_1.DIAGNOSISTYPEID,'~')) AS UPDATEKEY
    ,NULL AS OPERATION_TYPE
    ,NULL AS OPERATION_TIMESTAMP
    ,PB_JOINER_2_1.EDW_DELETE_FLG AS ETL_DELETE_FLG
    ,CASE WHEN PB_JOINER_2_1.EDW_DELETE_FLG = 'Y' AND PB_JOINER_2_1.lkp_ETL_DELETE_DTTM IS NULL THEN CURRENT_DATE() 
        WHEN PB_JOINER_2_1.EDW_DELETE_FLG = 'Y' AND PB_JOINER_2_1.lkp_ETL_DELETE_DTTM IS NOT NULL THEN PB_JOINER_2_1.lkp_ETL_DELETE_DTTM 
        ELSE NULL END ETL_DELETE_DTTM 
    ,PB_JOINER_2_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,PB_JOINER_2_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
	,LAST_MODIFIED_DATE
 FROM PB_JOINER_2 PB_JOINER_2_1
)
select HELIX_DB_STG_DEV.STG_CLINICAL.SEQ_ICD10DXID.NEXTVAL as OP_VISIT_ICD10DX_ID, 
	OPVISITID as OP_VISIT_ID ,
	PATIENTID as PATIENT_ID ,
	MRN ,
	SEEN ,
	ICD10DXPOS as ICD10DX_POS ,
	ICD10DXLINE as ICD10DX_LINE ,
	NATIVEOPVISITID as NATIVE_OP_VISIT_ID ,
	ICD10DXCODE as ICD10DX_CODE ,
	ICD10DXID as ICD10DX_ID ,
	NATIVEICD10DXID as NATIVE_ICD10DX_ID ,
	DIAGNOSISTYPEID as DIAGNOSIS_TYPE_ID ,
	NATIVEDIAGNOSISTYPEID as NATIVE_DIAGNOSIS_TYPE_ID ,
	SOURCEDATE as SOURCE_DATE ,
	SOURCESYSTEM as SOURCE_SYSTEM ,
	UPDATEKEY as UPDATE_KEY ,
	ACCTNUMID as ACCT_NUM_ID ,
	NATIVEACCTNUMID as NATIVE_ACCT_NUM_ID ,
	PROVIDERID as PROVIDER_ID ,
	NATIVEPROVIDERNUM as NATIVE_PROVIDER_ID ,
	ETL_DELETE_FLG ,
	ETL_DELETE_DTTM ,
	CHARGE_LINE_BILLING_SYSTEM_ID ,
	NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
	NATIVETRANSACTIONID as NATIVE_TRANSACTION_ID ,
	NATIVETRANSDXID as NATIVE_TRANS_DX_ID ,
	'EPIC' as DATA_SOURCE_NAME ,
	LAST_MODIFIED_DATE,
	{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
	from FINAL_PB
	
{% if is_incremental() %}
    WHERE FINAL_PB.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLINICAL_OPVISITS_ICD10DX_PB.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	