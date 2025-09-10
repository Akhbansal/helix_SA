--Model to load incremental data to STG_CLINICAL_OPVISITS_ICD10DX_HB
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_OPVISITS_ICD10DX_HB',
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
WITH PENC_HB AS 
(
SELECT 
DISTINCT
    TO_CHAR(TO_NUMBER(penc.pat_enc_csn_id)) AS NativeOpvisitID
FROM
    {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} penc
     LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_APPT_STATUS') }} ap ON ap.appt_status_c = penc.appt_status_c
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_F_SCHED_APPT') }}  a ON a.pat_enc_csn_id = penc.pat_enc_csn_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat ON penc.pat_id = pat.pat_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.hsp_account_id = penc.hsp_account_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_DX_LIST') }} dxl ON dxl.hsp_account_id = penc.hsp_account_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list ON dxl.dx_id = icd10list.dx_id
    -- LEFT JOIN $$OwnerName.hsp_acct_last_update lu ON lu.hsp_account_id = penc.hsp_account_id
WHERE
    nvl(penc.checkin_time, penc.appt_time) <= CURRENT_DATE()
 
UNION
SELECT /*+ PARALLEL(cr,8) PARALLEL(h,8) PARALLEL(pe,8) */    
DISTINCT
   TO_CHAR(TO_NUMBER(pe.pat_enc_csn_id)) AS NativeOpvisitID
    
FROM
    
    {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_DX_LIST') }} h 
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} pe ON pe.hsp_account_id = h.HSP_ACCOUNT_ID
WHERE
    h.hsp_account_id IS NULL
),
HB_10DX AS 
(
    SELECT DISTINCT OPVISITSICD10DX.OP_VISIT_ICD10DX_ID AS OpVisitIcd10dxID
    ,OPVISITSICD10DX.Icd10dx_Pos AS Icd10dxPos
    ,OPVISITSICD10DX.Native_Op_Visit_ID AS NativeOpVisitID
    FROM {{ source('helix_analytics_de_proj_stg','STG_CLINICAL_OPVISITS_ICD10DX') }}  OPVISITSICD10DX
    WHERE ETL_DELETE_FLG='N' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='8'
),
HB_JOINER_1 AS 
(
    SELECT DISTINCT HB_10DX1.OpVisitIcd10dxID
    ,HB_10DX1.Icd10dxPos
    ,HB_10DX1.NativeOpVisitID AS NativeOpVisitID
    FROM PENC_HB PENC_HB1
    INNER JOIN HB_10DX HB_10DX1
    ON PENC_HB1.NativeOpvisitID = HB_10DX1.NativeOpVisitID
),
HB_PENC_PAT AS 
(
SELECT   
DISTINCT
    penc.pat_enc_csn_id
  , penc.pat_id
  , pat.pat_mrn_id
  , penc.hsp_account_id
  ,nvl2(PENC.CHECKIN_TIME,PENC.APPT_TIME, PENC.CONTACT_DATE)  seen
  , dxl.line
  , dxl.dx_id
  , icd10list.code
  , penc.visit_prov_id
  , icd10list.line as line2
  , hsp.init_coding_date
  , null  AS deployment_id
  ,penc.LAST_MODIFIED_DATE
    
FROM
    {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} penc
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_APPT_STATUS') }} ap ON ap.appt_status_c = penc.appt_status_c
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_F_SCHED_APPT') }} a ON a.pat_enc_csn_id = penc.pat_enc_csn_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat ON penc.pat_id = pat.pat_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.hsp_account_id = penc.hsp_account_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_DX_LIST') }} dxl ON dxl.hsp_account_id = penc.hsp_account_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDG_CURRENT_ICD10') }} icd10list ON dxl.dx_id = icd10list.dx_id
WHERE
      nvl2(PENC.CHECKIN_TIME,PENC.APPT_TIME, PENC.CONTACT_DATE)  <= current_date() 

),
HB_EXP1 AS 
(
SELECT DISTINCT 
HB_PENC_PAT1.PAT_MRN_ID AS MRN 
,HB_PENC_PAT1.SEEN AS SEEN 
,HB_PENC_PAT1.LINE AS ICD10DXPOS
,HB_PENC_PAT1.LINE AS ICD10DXLINE
,TO_CHAR(HB_PENC_PAT1.PAT_ENC_CSN_ID) AS NATIVEOPVISITID
,TO_CHAR(TO_NUMBER(HB_PENC_PAT1.DX_ID)) AS NATIVETRANSACTIONID
,TO_CHAR(CAST(HB_PENC_PAT1.PAT_ENC_CSN_ID AS NUMBER)) ||'-'|| TO_CHAR(CAST(HB_PENC_PAT1.LINE AS NUMBER)) ||'-'|| TO_CHAR(CAST(HB_PENC_PAT1.LINE2 AS NUMBER)) AS NATIVETRANSDXID
--,LTRIM(RTRIM(HB_PENC_PAT1.tx_id_icd10dxpos)) AS NATIVETRANSDXID
,TO_CHAR(HB_PENC_PAT1.DX_ID) AS NATIVEICD10DXID
,HB_PENC_PAT1.code AS ICD10DXCODE
,HB_PENC_PAT1.init_coding_date AS SOURCEDATE
,TO_CHAR(TO_NUMBER(HB_PENC_PAT1.HSP_ACCOUNT_ID)) AS NATIVEACCTNUMID
,LTRIM(RTRIM(HB_PENC_PAT1.VISIT_PROV_ID)) AS  NATIVEPROVIDERID 
,HB_PENC_PAT1.deployment_id AS DELETE_RECORD
,'35' AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
,LAST_MODIFIED_DATE
 FROM HB_PENC_PAT HB_PENC_PAT1   
),
FETCH_HB_MRN AS 
(
        SELECT DISTINCT 
        	CASE WHEN MergeMRN1.New_MRN IS NOT NULL THEN LTRIM(RTRIM(MergeMRN1.New_MRN)) 
        	     ELSE LTRIM(RTRIM(HB_EXP1_1.MRN)) END AS LKP_MRN_ID
        FROM HB_EXP1 HB_EXP1_1
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_MERGE_MRN') }} MergeMRN1 ON HB_EXP1_1.MRN = MergeMRN1.Old_MRN 
),
FETCH_HB_MAPPLET AS 
(
        SELECT DISTINCT 
        Patients1.NATIVE_PATIENT_ID AS PatientID
        ,Patients1.date_of_birth AS DOB
        ,Patients1.MRN AS MRN 
        FROM FETCH_HB_MRN FETCH_MRN1
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT') }} Patients1 ON FETCH_MRN1.LKP_MRN_ID = Patients1.MRN
),
HB_EXP2 AS
(
    SELECT DISTINCT 
    OpVisitsIcd10dx1.OpVisitIcd10DxID AS lkp_OpVisitIcd10dxID
    ,OpVisitsIcd10dx1.UPDATEKEY AS lkp_UpdateKey
    ,OpVisits1.OP_VISIT_ID_SK AS OPVISITID
    ,FETCH_HB_MAPPLET1.PatientID as PATIENTID
    ,FETCH_HB_MAPPLET1.MRN as MRN 
    ,HB_EXP1_1.SEEN AS SEEN
    ,HB_EXP1_1.ICD10DXPOS AS ICD10DXPOS
    ,HB_EXP1_1.ICD10DXLINE AS ICD10DXLINE
    ,HB_EXP1_1.NATIVEOPVISITID AS NATIVEOPVISITID
    ,HB_EXP1_1.NATIVETRANSACTIONID AS NATIVETRANSACTIONID
    ,HB_EXP1_1.NATIVETRANSDXID AS  NATIVETRANSDXID
    ,LookupICD10DX1.ICD10DX_ID AS ICD10DXID
    ,HB_EXP1_1.NATIVEICD10DXID AS NATIVEICD10DXID
    ,HB_EXP1_1.ICD10DXCODE AS ICD10DXCODE
    ,NULL AS DIAGNOSISTYPEID
    ,HB_EXP1_1.SOURCEDATE AS SOURCEDATE
    ,NULL AS ACCTNUMID
    ,HB_EXP1_1.NATIVEACCTNUMID AS NATIVEACCTNUMID
    ,NULL AS NATIVEDIAGNOSISTYPEID
    ,XWalkProvidersEpic1.XWALK_PROVIDERS_EPIC_ID AS PROVIDERID
    ,HB_EXP1_1.NATIVEPROVIDERID AS NATIVEPROVIDERNUM
    ,LookupChargeLineBillSystem1.BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,HB_EXP1_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,OpVisitsIcd10dx1.ETL_DELETE_FLG AS lkp_EDW_DELETE_FLG
    ,OpVisitsIcd10dx1.ETL_DELETE_DTTM AS lkp_EDW_DELETE_DTTM
    ,HB_EXP1_1.DELETE_RECORD AS DELETE_RECORD
	,HB_EXP1_1.LAST_MODIFIED_DATE
    FROM HB_EXP1 HB_EXP1_1
    LEFT JOIN (SELECT DISTINCT 
        Op_Visit_Icd10Dx_ID as OpVisitIcd10DxID,
        Update_Key as UpdateKey, 
        ETL_DELETE_FLG as ETL_DELETE_FLG,
        ETL_DELETE_DTTM as ETL_DELETE_DTTM,
        Native_Trans_Dx_ID as NativeTransDxID, 
        Icd10Dx_Line as Icd10DxLine 
        FROM {{ source('helix_analytics_de_proj_stg','STG_CLINICAL_OPVISITS_ICD10DX') }}
        WHERE Source_System='EPIC' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='8') OpVisitsIcd10dx1
    ON HB_EXP1_1.NATIVETRANSDXID = OpVisitsIcd10dx1.NativeTransDxID AND HB_EXP1_1.Icd10DxLine = OpVisitsIcd10dx1.Icd10DxLine
    LEFT JOIN (SELECT DISTINCT * FROM  {{ source('helix_analytics_de_proj_cdw','FACT_OUTPATIENT_ENCOUNTER') }} WHERE Native_Op_Visit_ID IS NOT NULL) OpVisits1 
	ON HB_EXP1_1.NativeOpVisitID = OpVisits1.Native_Op_Visit_ID 
    LEFT JOIN FETCH_HB_MAPPLET FETCH_HB_MAPPLET1 ON HB_EXP1_1.MRN = FETCH_HB_MAPPLET1.MRN
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ICD10DX') }} LookupICD10DX1 ON HB_EXP1_1.Icd10dxCode  = LookupICD10DX1.ICD10DX_CODE_DECIMAL 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }} XWalkProvidersEpic1 ON HB_EXP1_1.NATIVEPROVIDERID = XWalkProvidersEpic1.Native_Provider_Id 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CHARGE_BILLING_SYSTEM') }} LookupChargeLineBillSystem1 ON HB_EXP1_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID = LookupChargeLineBillSystem1.NATIVE_BILLING_SYSTEM_ID
),
HB_JOINER_2 AS 
(
 SELECT DISTINCT 
    HB_EXP2_1.lkp_OpVisitIcd10DxID AS lkp_OpVisitIcd10dxID
    ,HB_EXP2_1.lkp_UPDATEKEY AS lkp_UpdateKey

    ,HB_EXP2_1.OPVISITID AS OPVISITID
    ,HB_EXP2_1.PatientID as PATIENTID
    ,HB_EXP2_1.MRN as MRN 
    ,HB_EXP2_1.SEEN AS SEEN
    ,HB_EXP2_1.ICD10DXPOS AS ICD10DXPOS
    ,HB_EXP2_1.ICD10DXLINE AS ICD10DXLINE
    ,HB_EXP2_1.NATIVEOPVISITID AS NATIVEOPVISITID
    ,HB_EXP2_1.NATIVETRANSACTIONID AS NATIVETRANSACTIONID
    ,HB_EXP2_1.NATIVETRANSDXID AS  NATIVETRANSDXID
    ,HB_EXP2_1.ICD10DXID AS ICD10DXID
    ,HB_EXP2_1.NATIVEICD10DXID AS NATIVEICD10DXID
    ,HB_EXP2_1.ICD10DXCODE AS ICD10DXCODE
    ,HB_EXP2_1.DIAGNOSISTYPEID AS DIAGNOSISTYPEID
    ,HB_EXP2_1.SOURCEDATE AS SOURCEDATE
    ,HB_EXP2_1.ACCTNUMID AS ACCTNUMID
    ,HB_EXP2_1.NATIVEACCTNUMID AS NATIVEACCTNUMID
    ,HB_EXP2_1.NATIVEDIAGNOSISTYPEID AS NATIVEDIAGNOSISTYPEID
    ,HB_EXP2_1.PROVIDERID AS PROVIDERID
    ,HB_EXP2_1.NATIVEPROVIDERNUM AS NATIVEPROVIDERNUM

    ,HB_EXP2_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,HB_EXP2_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,HB_EXP2_1.lkp_EDW_DELETE_FLG AS lkp_ETL_DELETE_FLG
    ,HB_EXP2_1.lkp_EDW_DELETE_DTTM AS lkp_ETL_DELETE_DTTM
    ,HB_EXP2_1.DELETE_RECORD AS DELETEROW
    ,HB_JOINER_1_1.OPVISITICD10DXID AS OpVisitIcd10dxID_del
    ,HB_JOINER_1_1.ICD10DXPOS AS Icd10dxPos_del
--     ,IIF(isnull(in_OpVisitIcd10dxID_del)=FALSE and isnull(lkp_OpVisitIcd10dxID)=TRUE,'Y',
-- IIF(isnull(DELETE_RECORD)=FALSE,'Y','N'))
    ,CASE WHEN HB_JOINER_1_1.OPVISITICD10DXID IS NOT NULL AND HB_EXP2_1.lkp_OpVisitIcd10DxID IS NULL THEN 'Y'  
        WHEN HB_EXP2_1.DELETE_RECORD IS NOT NULL THEN 'Y'
        ELSE 'N' END EDW_DELETE_FLG 
	,HB_EXP2_1.LAST_MODIFIED_DATE

FROM HB_EXP2 HB_EXP2_1 
INNER JOIN HB_JOINER_1 HB_JOINER_1_1 
ON HB_EXP2_1.lkp_OpVisitIcd10dxID = HB_JOINER_1_1.OpVisitIcd10dxID
),
FINAL_HB AS (
SELECT DISTINCT 
    HB_JOINER_2_1.OPVISITID AS OPVISITID
    ,HB_JOINER_2_1.PatientID as PATIENTID
    ,HB_JOINER_2_1.MRN as MRN 
    ,HB_JOINER_2_1.SEEN AS SEEN
    ,HB_JOINER_2_1.ICD10DXPOS AS ICD10DXPOS
    ,HB_JOINER_2_1.ICD10DXLINE AS ICD10DXLINE
    ,HB_JOINER_2_1.NATIVEOPVISITID AS NATIVEOPVISITID
    ,HB_JOINER_2_1.NATIVETRANSACTIONID AS NATIVETRANSACTIONID
    ,HB_JOINER_2_1.NATIVETRANSDXID AS  NATIVETRANSDXID
    ,HB_JOINER_2_1.ICD10DXID AS ICD10DXID
    ,HB_JOINER_2_1.NATIVEICD10DXID AS NATIVEICD10DXID
    ,HB_JOINER_2_1.ICD10DXCODE AS ICD10DXCODE
    ,HB_JOINER_2_1.DIAGNOSISTYPEID AS DIAGNOSISTYPEID
    ,HB_JOINER_2_1.SOURCEDATE AS SOURCEDATE
    ,HB_JOINER_2_1.ACCTNUMID AS ACCTNUMID
    ,HB_JOINER_2_1.NATIVEACCTNUMID AS NATIVEACCTNUMID
    ,HB_JOINER_2_1.NATIVEDIAGNOSISTYPEID AS NATIVEDIAGNOSISTYPEID
    ,HB_JOINER_2_1.PROVIDERID AS PROVIDERID
    ,HB_JOINER_2_1.NATIVEPROVIDERNUM AS NATIVEPROVIDERNUM
    ,NULL AS SOURCESYSTEM
    ,MD5(RTRIM(HB_JOINER_2_1.OPVISITID || '~' ||HB_JOINER_2_1.ICD10DXPOS || '~' ||HB_JOINER_2_1.ICD10DXID || '~' ||HB_JOINER_2_1.ICD10DXCODE || '~' ||HB_JOINER_2_1.DIAGNOSISTYPEID,'~')) AS UPDATEKEY
    ,NULL AS OPERATION_TYPE
    ,NULL AS OPERATION_TIMESTAMP
    ,HB_JOINER_2_1.EDW_DELETE_FLG AS ETL_DELETE_FLG
    ,CASE WHEN HB_JOINER_2_1.EDW_DELETE_FLG = 'Y' AND HB_JOINER_2_1.lkp_ETL_DELETE_DTTM IS NULL THEN CURRENT_DATE() 
        WHEN HB_JOINER_2_1.EDW_DELETE_FLG = 'Y' AND HB_JOINER_2_1.lkp_ETL_DELETE_DTTM IS NOT NULL THEN HB_JOINER_2_1.lkp_ETL_DELETE_DTTM
        ELSE NULL END ETL_DELETE_DTTM 
    ,HB_JOINER_2_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,HB_JOINER_2_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
	,LAST_MODIFIED_DATE
FROM HB_JOINER_2 HB_JOINER_2_1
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
	from FINAL_HB
	
{% if is_incremental() %}
    WHERE FINAL_HB.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLINICAL_OPVISITS_ICD10DX_HB.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}