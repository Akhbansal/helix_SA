--Model to load incremental data to STG_CLINICAL_INPATIENT_CPT4_HB2
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_INPATIENT_CPT4_HB2',
    unique_key=['NATIVE_INPATIENT_ID','CPT4_POS','CPT4_ID','CPT4_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_EAP'),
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

WITH CPTLIST as
-- Valid CPT codes
(
  SELECT DISTINCT  ot.CPT_CODE
FROM 
 (SELECT e.PROC_ID, max(o.CONTACT_DATE_REAL) AS CONTACT_DATE_REAL FROM {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP') }} e 
 LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP_OT') }} o ON o.PROC_ID=e.PROC_ID GROUP BY e.PROC_ID)x
JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP_OT') }} ot ON ot.PROC_ID=x.PROC_ID AND x.CONTACT_DATE_REAL=ot.CONTACT_DATE_REAL
JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_CODE_TYPE') }} ct ON ct.CODE_TYPE_C=ot.CODE_TYPE_C
JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP') }} p ON p.PROC_ID=ot.PROC_ID --AND p.PROC_CODE=ot.CPT_CODE
LEFT JOIN (SELECT CPT_CODE, count(DISTINCT PROC_ID) FROM {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP_OT') }}
WHERE CPT_CODE IS NOT NULL GROUP BY CPT_CODE HAVING count(DISTINCT PROC_ID)>1)d ON d.CPT_CODE=ot.CPT_CODE 
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_DEL_STATUS') }} z ON z.DEL_STATUS_C=p.RECORD_STATE_EAP_C
WHERE  ct.NAME IN ('CPT(R)','HCPCS','ASA','ADA')
AND d.CPT_CODE IS NULL 
union
SELECT DISTINCT  ot.CPT_CODE
FROM 
(SELECT e.PROC_ID, max(o.CONTACT_DATE_REAL) AS CONTACT_DATE_REAL FROM {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP') }} e 
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP_OT') }} o ON o.PROC_ID=e.PROC_ID GROUP BY e.PROC_ID)x
JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP_OT') }} ot ON ot.PROC_ID=x.PROC_ID AND x.CONTACT_DATE_REAL=ot.CONTACT_DATE_REAL
JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_CODE_TYPE') }} ct ON ct.CODE_TYPE_C=ot.CODE_TYPE_C
JOIN (SELECT CPT_CODE, count(DISTINCT PROC_ID) FROM {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP_OT') }} WHERE CPT_CODE IS NOT NULL GROUP BY CPT_CODE HAVING count(DISTINCT PROC_ID)>1)d ON d.CPT_CODE=ot.CPT_CODE 
JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP') }} p ON p.PROC_ID=ot.PROC_ID AND p.PROC_CODE=ot.CPT_CODE
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_DEL_STATUS') }} z ON z.DEL_STATUS_C=p.RECORD_STATE_EAP_C
WHERE  ct.NAME IN ('CPT(R)','HCPCS','ASA','ADA')
),
INPAT_ENCOUNTERS as
--  valid Inpatient Encounters
(
select  pat_enc_csn_id from {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} 
where  INP_ADM_DATE is not null
and HOSP_ADMSN_TIME  is not NULL
and ADT_PATIENT_STAT_C <> 6
),
UPDATED_ACCOUNTS as
 -- Account IDs or recently updated accounts or Encounters
(
      SELECT HSP_ACCOUNT_ID from {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_LAST_UPDATE') }}
    --   where INST_OF_UPDATE_DTTM>=to_date('$$StartDate','mm/dd/yyyy hh24:mi:ss')
    --    AND INST_OF_UPDATE_DTTM<=to_date('$$EndDate','mm/dd/yyyy hh24:mi:ss')
    UNION
       SELECT enc.HSP_ACCOUNT_ID from 
       --$$clrmmcust_schema.CDC_PAT_ENC_HSP cr                             -- EPIC Upgrade 7-17-2020, CR_STAT_ALTER Replacement
       --INNER JOIN 
       {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }}  enc
    --    ON cr.PAT_ENC_CSN_ID = enc.PAT_ENC_CSN_ID
        --   WHERE CR_UPD_DATE>=to_date('$$StartDate','mm/dd/yyyy hh24:mi:ss')
        --   AND CR_UPD_DATE<=to_date('$$EndDate','mm/dd/yyyy hh24:mi:ss')
        UNION
    -- accountids of updated Inpatient transactions
      SELECT trans.HSP_ACCOUNT_ID FROM   {{ source('helix_analytics_de_proj_raw','RAW_HSP_TRANSACTIONS') }} trans
      INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }}  enc2
        ON trans.HSP_ACCOUNT_ID = enc2.HSP_ACCOUNT_ID
          and  INP_ADM_DATE is not null
          and HOSP_ADMSN_TIME  is not NULL
          and ADT_PATIENT_STAT_C <> 6
    --   WHERE service_date >=to_date('$$StartDate','mm/dd/yyyy hh24:mi:ss') 
    --   AND  service_date <=to_date('$$EndDate','mm/dd/yyyy hh24:mi:ss')          
)
,HB2_SQ AS 
(
 select DISTINCT pat.pat_id,
             pat.pat_mrn_id AS pat_mrn_id, 
             hsp.pat_enc_csn_id AS pat_enc_csn_id, 
             hsp.hsp_account_id AS hsp_account_id,
            tran.tx_id, 
            tran.cpt_code AS cpt_code,
            tran.service_date AS service_date, 
            tran.billing_prov_id AS billing_prov_id,
            rank() over (partition by hsp.hsp_account_id order by tran.tx_id) as CPT4Pos
    from {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat
    join {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }}  hsp
        on pat.pat_id = hsp.pat_id
    join  {{ source('helix_analytics_de_proj_raw','RAW_HSP_TRANSACTIONS') }} tran
        on hsp.hsp_account_id = tran.hsp_account_id
    where ACCT_CLASS_HA_C in (101,107,108,121,131,132) -- inpatient classes
   and tran.cpt_code in (select CPT_CODE from CPTLIST)
    -- valid inpatient accounts
and hsp.pat_enc_csn_id in
(
SELECT PAT_ENC_CSN_ID from INPAT_ENCOUNTERS
)
 -- date control
    and 
       hsp.hsp_account_id in
       (
      SELECT HSP_ACCOUNT_ID from UPDATED_ACCOUNTS
       )
ORDER BY PAT_ENC_CSN_ID, TX_ID
)
,EXP_HSP_ACCT_CPT AS 
(
    SELECT 
    TO_CHAR(HB2_SQ_1.pat_enc_csn_id) AS out_PAT_ENC_CSN_ID
    ,HB2_SQ_1.pat_mrn_id AS MRN
    ,TO_CHAR(HB2_SQ_1.hsp_account_id) AS NativeAcctNumID
    ,CPT4Pos AS CPT4Pos
    ,TX_ID AS NativeTransactionID
    ,cpt_code AS NativeCpt4ID
    ,cpt_code AS Cpt4Code
    ,service_date AS ProcedureDate
    ,billing_prov_id AS NativeProviderID
    ,TRUNC(service_date, 'DAY') AS out_SourceDate
    ,'HSP_TRANS' AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,NULL AS DELETEROW
    FROM HB2_SQ HB2_SQ_1
)
,FETCH_MRN AS 
(
    SELECT DISTINCT
        CASE WHEN MergeMRN1.New_MRN IS NOT NULL THEN LTRIM(RTRIM(MergeMRN1.New_MRN)) 
                ELSE LTRIM(RTRIM(STG_LOAD1.MRN)) END AS LKP_MRN_ID
    FROM EXP_HSP_ACCT_CPT STG_LOAD1
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_MERGE_MRN') }}  MergeMRN1 ON STG_LOAD1.MRN = MergeMRN1.Old_MRN 
),
FETCH_MAPPLET AS 
(
    SELECT DISTINCT 
    Patients1.PATIENT_ID AS PATIENTID 
    ,Patients1.DATE_OF_BIRTH AS DOB
    ,Patients1.MRN AS MRN 
    FROM FETCH_MRN FETCH_MRN1
    LEFT JOIN  (SELECT * FROM {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT') }}  WHERE  B_TEST_PATIENT=0) Patients1 ON FETCH_MRN1.LKP_MRN_ID = Patients1.MRN
)
,EXP_LOOKUPS_ANCHOR AS 
(
    SELECT DISTINCT 
    INPATIENTS_CPT4_1.INPATIENT_CPT4_ID AS lkp_InpatientCpt4ID
    ,INPATIENTS_CPT4_1.UPDATE_KEY AS lkp_UpdateKey
    ,INPATIENTS_CPT4_1.ETL_DELETE_FLG AS lkp_EDW_DELETE_FLG
    ,INPATIENTS_CPT4_1.ETL_DELETE_DTTM AS lkp_EDW_DELETE_DTTM
    --IIF(NOT ISNULL(in_InpatientID),in_InpatientID,IIF(ISNULL(in_InpatientID) AND ISNULL(NativeInpatientID),-1,0))
    --IIF(NOT ISNULL(in_InpatientID),in_InpatientID,IIF(ISNULL(in_InpatientID) AND ISNULL(NativeInpatientID),-1,0))
    ,CASE WHEN INPATIENTS_1.INPATIENT_ID_SK  IS NOT NULL THEN INPATIENTS_1.INPATIENT_ID_SK
          WHEN INPATIENTS_1.INPATIENT_ID_SK IS NULL AND EXP_HSP_ACCT_CPT_1.out_PAT_ENC_CSN_ID IS NULL THEN -1 
          ELSE 0 END AS out_InpatientID
    --IIF(NOT ISNULL(in_PatientID),in_PatientID,IIF(ISNULL(in_PatientID) AND ISNULL(MRN),-1,0))
    --IIF(NOT ISNULL(in_PatientID),in_PatientID,IIF(ISNULL(in_PatientID) AND ISNULL(MRN),-1,0))
    ,CASE WHEN FETCH_MAPPLET1.PATIENTID IS NOT NULL THEN FETCH_MAPPLET1.PATIENTID
          WHEN FETCH_MAPPLET1.PATIENTID IS NULL AND FETCH_MAPPLET1.MRN IS NULL THEN -1
          ELSE 0 END AS out_PatientID
    ,EXP_HSP_ACCT_CPT_1.MRN AS MRN
    ,EXP_HSP_ACCT_CPT_1.NativeAcctNumID AS NativeAcctNumID
    ,EXP_HSP_ACCT_CPT_1.Cpt4Pos AS Cpt4Pos
    ,EXP_HSP_ACCT_CPT_1.out_PAT_ENC_CSN_ID AS NativeInpatientID
    ,EXP_HSP_ACCT_CPT_1.NativeTransactionID AS NativeTransactionID
    --IIF(NOT ISNULL(in_Cpt4ID),in_Cpt4ID,IIF(ISNULL(in_Cpt4ID) AND ISNULL(NativeCpt4ID),-1,0))
    --IIF(NOT ISNULL(in_Cpt4ID),in_Cpt4ID,IIF(ISNULL(in_Cpt4ID) AND ISNULL(NativeCpt4ID),-1,0))
    ,CASE WHEN LookupCPT4_1.CPT4_ID_SK IS NOT NULL THEN LookupCPT4_1.CPT4_ID_SK
          WHEN LookupCPT4_1.CPT4_ID_SK IS NULL AND EXP_HSP_ACCT_CPT_1.NativeCpt4ID IS NULL THEN -1
          ELSE 0 END AS out_Cpt4ID
    ,EXP_HSP_ACCT_CPT_1.NativeCpt4ID AS NativeCpt4ID
    ,EXP_HSP_ACCT_CPT_1.Cpt4Code AS Cpt4Code
    ,EXP_HSP_ACCT_CPT_1.ProcedureDate AS ProcedureDate
    ,TO_NUMBER(TO_CHAR(EXP_HSP_ACCT_CPT_1.ProcedureDate, 'YYYYMMDD')) AS out_ProcedureDateKey
    --IIF(NOT ISNULL(in_ProviderID),in_ProviderID,IIF(ISNULL(in_ProviderID) AND ISNULL(NativeProviderID),-1,0))
    ,CASE WHEN XWalkProvidersEpic_1.PROVIDER_ID IS NOT NULL THEN XWalkProvidersEpic_1.PROVIDER_ID
          WHEN XWalkProvidersEpic_1.PROVIDER_ID IS NULL AND EXP_HSP_ACCT_CPT_1.NativeProviderID IS NULL THEN -1
          ELSE 0 END AS out_ProviderID
    ,EXP_HSP_ACCT_CPT_1.NativeProviderID AS NativeProviderID
    ,EXP_HSP_ACCT_CPT_1.out_SourceDate AS SourceDate
    ,NULL AS Rvu
    ,NULL AS WRvu
    ,NULL AS ChargeAmt
    ,NULL AS Units
    --IIF(NOT ISNULL(in_CHARGE_LINE_BILLING_SYSTEM_ID),in_CHARGE_LINE_BILLING_SYSTEM_ID,IIF(ISNULL(in_CHARGE_LINE_BILLING_SYSTEM_ID) AND ISNULL(NATIVE_CHG_LINE_BILL_SYSTEM_ID),-1,0))
    
    --IIF(NOT ISNULL(in_CHARGE_LINE_BILLING_SYSTEM_ID),in_CHARGE_LINE_BILLING_SYSTEM_ID,IIF(ISNULL(in_CHARGE_LINE_BILLING_SYSTEM_ID) AND ISNULL(NATIVE_CHG_LINE_BILL_SYSTEM_ID),-1,0))
    ,CASE WHEN EXP_HSP_ACCT_CPT_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID IS NOT NULL THEN EXP_HSP_ACCT_CPT_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID
          WHEN EXP_HSP_ACCT_CPT_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID IS NULL AND LookupChargeLineBillSystem_1.BILLING_SYSTEM_ID IS NULL THEN '-1' 
          ELSE '0' END AS out_CHARGE_LINE_BILLING_SYSTEM_ID
   -- , AS out_CHARGE_LINE_BILLING_SYSTEM_ID
    ,EXP_HSP_ACCT_CPT_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,EXP_HSP_ACCT_CPT_1.DELETEROW AS DELETEROW

    --IIF(isnull(lkp_InpatientCpt4ID_del)=FALSE and ISNULL(lkp_InpatientCpt4ID)=TRUE,'Y',IIF(isnull(DELETEROW)=FALSE,'Y','N'))
    --lkp_InpatientCpt4ID_del IS NULL
    ,CASE WHEN INPATIENTS_CPT4_1.INPATIENT_CPT4_ID IS NULL THEN 'Y' 
          WHEN EXP_HSP_ACCT_CPT_1.DELETEROW IS NOT NULL THEN 'Y'
          ELSE 'N' END AS EDW_DELETE_FLG

    --IIF(isnull(lkp_InpatientCpt4ID_del)=FALSE and ISNULL(lkp_InpatientCpt4ID)=TRUE,CURRENT_TIMESTAMP,IIF(isnull(DELETEROW)=FALSE and isnull(lkp_EDW_DELETE_DTTM)=FALSE,lkp_EDW_DELETE_DTTM,IIF(isnull(DELETEROW)=FALSE and isnull(lkp_EDW_DELETE_DTTM)=TRUE,CURRENT_TIMESTAMP,null)))
    --lkp_InpatientCpt4ID_del IS NULL
    ,CASE WHEN INPATIENTS_CPT4_1.INPATIENT_CPT4_ID IS NULL THEN CURRENT_TIMESTAMP 
          WHEN EXP_HSP_ACCT_CPT_1.DELETEROW IS NOT NULL AND INPATIENTS_CPT4_1.ETL_DELETE_DTTM IS NOT NULL THEN INPATIENTS_CPT4_1.ETL_DELETE_DTTM
          WHEN EXP_HSP_ACCT_CPT_1.DELETEROW IS NOT NULL AND INPATIENTS_CPT4_1.ETL_DELETE_DTTM IS NULL THEN CURRENT_TIMESTAMP 
          ELSE NULL END AS EDW_DELETE_DTTM
    ,'INFORMATICA' AS ETLProcess
    ,CURRENT_TIMESTAMP AS Sess_Starttime
    ,'EPIC' AS SOURCE_SYSTEM 
    FROM EXP_HSP_ACCT_CPT EXP_HSP_ACCT_CPT_1
    LEFT JOIN (SELECT * FROM {{ this }}  
    WHERE DATA_SOURCE_NAME='EPIC' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='HSP_TRANS')INPATIENTS_CPT4_1 
    ON EXP_HSP_ACCT_CPT_1.NativeTransactionID = INPATIENTS_CPT4_1.NATIVE_TRANSACTION_ID 
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER') }}  WHERE SOURCE_SYSTEM = 'EPIC') INPATIENTS_1 
    ON INPATIENTS_1.NATIVE_INPATIENT_ID = EXP_HSP_ACCT_CPT_1.out_PAT_ENC_CSN_ID
    LEFT JOIN FETCH_MAPPLET FETCH_MAPPLET1 ON EXP_HSP_ACCT_CPT_1.MRN = FETCH_MAPPLET1.MRN
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CPT4') }}  LookupCPT4_1 ON EXP_HSP_ACCT_CPT_1.Cpt4Code = LookupCPT4_1.Cpt4_Code 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }}  XWalkProvidersEpic_1 
    ON EXP_HSP_ACCT_CPT_1.NativeProviderID = XWalkProvidersEpic_1.NATIVE_PROVIDER_ID 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CHARGE_BILLING_SYSTEM') }}  LookupChargeLineBillSystem_1 
    ON EXP_HSP_ACCT_CPT_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID =LookupChargeLineBillSystem_1.NATIVE_BILLING_SYSTEM_ID 
)
,EXP_TRANSFORM_ANCHOR AS 
(
    SELECT DISTINCT 
    EXP_LOOKUPS_ANCHOR_1.out_InpatientID AS InpatientID
    ,EXP_LOOKUPS_ANCHOR_1.out_PatientID AS PatientID
    ,EXP_LOOKUPS_ANCHOR_1.MRN AS MRN 
    ,EXP_LOOKUPS_ANCHOR_1.NativeAcctNumID AS NativeAcctNumID
    ,EXP_LOOKUPS_ANCHOR_1.Cpt4Pos AS Cpt4Pos
    ,EXP_LOOKUPS_ANCHOR_1.ETLProcess AS ETLProcess    
    ,EXP_LOOKUPS_ANCHOR_1.Sess_Starttime AS Sess_Starttime
    ,EXP_LOOKUPS_ANCHOR_1.NativeInpatientID AS NativeInpatientID
    ,EXP_LOOKUPS_ANCHOR_1.NativeTransactionID AS NativeTransactionID
    ,EXP_LOOKUPS_ANCHOR_1.out_Cpt4ID AS Cpt4ID
    ,EXP_LOOKUPS_ANCHOR_1.NativeCpt4ID AS NativeCpt4ID
    ,EXP_LOOKUPS_ANCHOR_1.Cpt4Code AS Cpt4Code
    ,EXP_LOOKUPS_ANCHOR_1.ProcedureDate AS ProcedureDate
    ,EXP_LOOKUPS_ANCHOR_1.out_ProcedureDateKey AS ProcedureDateKey
    ,EXP_LOOKUPS_ANCHOR_1.out_ProviderID AS ProviderID
    ,EXP_LOOKUPS_ANCHOR_1.NativeProviderID AS NativeProviderID
    ,EXP_LOOKUPS_ANCHOR_1.SourceDate AS SourceDate
    ,EXP_LOOKUPS_ANCHOR_1.Units AS Units
    ,EXP_LOOKUPS_ANCHOR_1.out_CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,EXP_LOOKUPS_ANCHOR_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,EXP_LOOKUPS_ANCHOR_1.RVU AS RVU
    ,EXP_LOOKUPS_ANCHOR_1.WRVU AS WRVU
    ,EXP_LOOKUPS_ANCHOR_1.CHARGEAMT AS CHARGEAMT
    ,EXP_LOOKUPS_ANCHOR_1.DELETEROW AS DELETEROW
    ,EXP_LOOKUPS_ANCHOR_1.EDW_DELETE_FLG AS ETL_DELETE_FLG
    ,EXP_LOOKUPS_ANCHOR_1.EDW_DELETE_DTTM AS EDW_DELETE_DTTM
    ,NULL AS ETL_DELETE_DTTM
    --,MD5(RTRIM(EXP_LOOKUPS_ANCHOR_1.out_InpatientID || '~' ||EXP_LOOKUPS_ANCHOR_1.out_PatientID || '~' || EXP_LOOKUPS_ANCHOR_1.MRN || '~' || EXP_LOOKUPS_ANCHOR_1.NativeAcctNumID || '~' ||     EXP_LOOKUPS_ANCHOR_1.Cpt4Pos || '~' || EXP_LOOKUPS_ANCHOR_1.NativeInpatientID || '~' || EXP_LOOKUPS_ANCHOR_1.NativeTransactionID || '~' || EXP_LOOKUPS_ANCHOR_1.out_Cpt4ID || '~' || EXP_LOOKUPS_ANCHOR_1.NativeCpt4ID || '~' ||     EXP_LOOKUPS_ANCHOR_1.Cpt4Code || '~' || EXP_LOOKUPS_ANCHOR_1.ProcedureDate || '~' ||     EXP_LOOKUPS_ANCHOR_1.out_ProviderID || '~' || EXP_LOOKUPS_ANCHOR_1.NativeProviderID || '~' || EXP_LOOKUPS_ANCHOR_1.RVU || '~' ||EXP_LOOKUPS_ANCHOR_1.WRVU || '~' ||EXP_LOOKUPS_ANCHOR_1.CHARGEAMT || '~' ||    EXP_LOOKUPS_ANCHOR_1.SourceDate || '~' ||EXP_LOOKUPS_ANCHOR_1.out_CHARGE_LINE_BILLING_SYSTEM_ID || '~' ||EXP_LOOKUPS_ANCHOR_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID || '~' ||EXP_LOOKUPS_ANCHOR_1.DELETEROW || '~' ||EXP_LOOKUPS_ANCHOR_1.Sess_Starttime|| '~' ||EXP_LOOKUPS_ANCHOR_1.SOURCE_SYSTEM || '~' ||EXP_LOOKUPS_ANCHOR_1.ETLProcess|| '~' ||EXP_LOOKUPS_ANCHOR_1.EDW_DELETE_FLG|| '~' ||EXP_LOOKUPS_ANCHOR_1.EDW_DELETE_DTTM)) AS UPDATEKEY
    
    ,MD5(RTRIM(EXP_LOOKUPS_ANCHOR_1.out_InpatientID || '~' ||EXP_LOOKUPS_ANCHOR_1.out_PatientID || '~' || EXP_LOOKUPS_ANCHOR_1.MRN || '~' || EXP_LOOKUPS_ANCHOR_1.NativeAcctNumID || '~' ||     EXP_LOOKUPS_ANCHOR_1.Cpt4Pos || '~' || EXP_LOOKUPS_ANCHOR_1.NativeInpatientID || '~' || EXP_LOOKUPS_ANCHOR_1.NativeTransactionID || '~' || EXP_LOOKUPS_ANCHOR_1.out_Cpt4ID || '~' || EXP_LOOKUPS_ANCHOR_1.NativeCpt4ID || '~' ||     EXP_LOOKUPS_ANCHOR_1.Cpt4Code || '~' || EXP_LOOKUPS_ANCHOR_1.ProcedureDate || '~' ||     EXP_LOOKUPS_ANCHOR_1.out_ProcedureDateKey || '~' ||     EXP_LOOKUPS_ANCHOR_1.out_ProviderID || '~' || EXP_LOOKUPS_ANCHOR_1.NativeProviderID || '~' ||    EXP_LOOKUPS_ANCHOR_1.SourceDate || '~' ||EXP_LOOKUPS_ANCHOR_1.out_CHARGE_LINE_BILLING_SYSTEM_ID || '~' ||EXP_LOOKUPS_ANCHOR_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID || '~' ||EXP_LOOKUPS_ANCHOR_1.Sess_Starttime|| '~' ||EXP_LOOKUPS_ANCHOR_1.SOURCE_SYSTEM || '~' ||EXP_LOOKUPS_ANCHOR_1.ETLProcess|| '~' ||EXP_LOOKUPS_ANCHOR_1.EDW_DELETE_FLG|| '~' ||EXP_LOOKUPS_ANCHOR_1.EDW_DELETE_DTTM)) AS UPDATEKEY
    FROM EXP_LOOKUPS_ANCHOR EXP_LOOKUPS_ANCHOR_1

)
,HB2_FINAL AS 
(
SELECT DISTINCT
    'INPATIENT' AS ENCOUNTER_TYPE
    ,HELIX_DB_STG_DEV.STG_CLINICAL.SEQ_CPT4ID.NEXTVAL AS INPATIENT_CPT4_ID
    ,EXP_TRANSFORM_ANCHOR_1.InpatientID AS INPATIENT_ID
    ,EXP_TRANSFORM_ANCHOR_1.NativeInpatientID AS NATIVE_INPATIENT_ID
    ,EXP_TRANSFORM_ANCHOR_1.Cpt4Pos AS CPT4_POS
    ,EXP_TRANSFORM_ANCHOR_1.Cpt4ID AS CPT4_ID
    ,EXP_TRANSFORM_ANCHOR_1.NativeCpt4ID AS NATIVE_CPT4_ID
    ,EXP_TRANSFORM_ANCHOR_1.Cpt4Code AS CPT4_CODE
    ,EXP_TRANSFORM_ANCHOR_1.ProcedureDate AS PROCEDURE_DATE
    ,EXP_TRANSFORM_ANCHOR_1.ProviderID AS PROVIDER_ID
    ,EXP_TRANSFORM_ANCHOR_1.NativeProviderID AS NATIVE_PROVIDER_ID
    ,EXP_TRANSFORM_ANCHOR_1.SourceDate AS SOURCE_DATE
    ,EXP_TRANSFORM_ANCHOR_1.NativeAcctNumID AS NATIVE_ACCT_NUM_ID
    ,EXP_TRANSFORM_ANCHOR_1.UPDATEKEY AS UPDATE_KEY
    ,EXP_TRANSFORM_ANCHOR_1.ETL_DELETE_FLG AS ETL_DELETE_FLG
    ,EXP_TRANSFORM_ANCHOR_1.Etl_DELETE_DTTM AS ETL_DELETE_DTTM
    ,EXP_TRANSFORM_ANCHOR_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,EXP_TRANSFORM_ANCHOR_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,EXP_TRANSFORM_ANCHOR_1.NativeTransactionID AS NATIVE_TRANSACTION_ID
    ,'EPIC' AS DATA_SOURCE_NAME
    ,EXP_TRANSFORM_ANCHOR_1.RVU AS RELATIVE_VALUE_UNIT
    ,EXP_TRANSFORM_ANCHOR_1.WRVU AS WORK_RELATIVE_VALUE_UNIT
    ,EXP_TRANSFORM_ANCHOR_1.CHARGEAMT AS CHARGE_AMOUNT
    ,EXP_TRANSFORM_ANCHOR_1.Units AS Units
    ,NULL AS LAST_MODIFIED_DATE
FROM EXP_TRANSFORM_ANCHOR EXP_TRANSFORM_ANCHOR_1

)

SELECT *, {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}  FROM HB2_FINAL

{% if is_incremental() %}
    WHERE HB2_FINAL.LAST_MODIFIED_DATE > (select 
            COALESCE(max(STG_CLINICAL_INPATIENT_CPT4_HB2.LAST_MODIFIED_DATE), '1900-01-01') 
            from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	         