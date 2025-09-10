--Model to load incremental data to STG_CLINICAL_INPATIENT_CPT4_HB1
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_INPATIENT_CPT4_HB1',
    unique_key=['NATIVE_INPATIENT_ID','CPT4_POS','CPT4_ID','CPT4_CODE'],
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

WITH INPAT_ENCOUNTERS as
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
      -- updated accounts
      SELECT HSP_ACCOUNT_ID from {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_LAST_UPDATE') }}
      -- where INST_OF_UPDATE_DTTM>= to_date('$$StartDate','mm/dd/yyyy hh24:mi:ss')
      --  AND INST_OF_UPDATE_DTTM<= to_date('$$EndDate','mm/dd/yyyy hh24:mi:ss')  
    -- UNION
    --   -- updated encounters
    --    SELECT enc.HSP_ACCOUNT_ID from $$clrmmcust_schema.CDC_PAT_ENC_HSP cr               -- EPIC Upgrade 7-17-2020, CR_STAT_ALTER Replacement
    --    INNER JOIN PAT_ENC_HSP enc
    --    ON cr.PAT_ENC_CSN_ID = enc.PAT_ENC_CSN_ID
          -- WHERE CR_UPD_DATE>= to_date('$$StartDate','mm/dd/yyyy hh24:mi:ss')
          -- AND CR_UPD_DATE<= to_date('$$EndDate','mm/dd/yyyy hh24:mi:ss')  
        UNION
    -- by code date
      SELECT HSP_ACCOUNT_ID FROM   {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_CPT_CODES') }} 
      -- WHERE CPT_CODE_DATE >= to_date('$$StartDate','mm/dd/yyyy hh24:mi:ss')
      -- AND  CPT_CODE_DATE <= to_date('$$EndDate','mm/dd/yyyy hh24:mi:ss')   
      -- UNION
      -- updated HSP_ACCT_CPT_CODES records
      -- SELECT to_number(HSP_ACCOUNT_ID) from $$clrmmcust_schema.CDC_HSP_ACCT_CPT_CODES                -- EPIC Upgrade 7-17-2020, CR_STAT_ALTER Replacement
          -- WHERE CR_UPD_DATE>= to_date('$$StartDate','mm/dd/yyyy hh24:mi:ss')
          -- AND CR_UPD_DATE<= to_date('$$EndDate','mm/dd/yyyy hh24:mi:ss')  
)
,HB1_SQ AS (
select distinct ht.LINE AS LINE, 
ht.CPT_CODE AS CPT_CODE, 
ht.CPT_CODE_DATE AS CPT_CODE_DATE, 
ht.CPT_PERF_PROV_ID AS CPT_PERF_PROV_ID, 
hsp.HSP_ACCOUNT_ID AS HSP_ACCOUNT_ID, 
hsp.PRIM_ENC_CSN_ID AS PRIM_ENC_CSN_ID, 
PENC.PAT_ID, 
PENC.PAT_ENC_CSN_ID, 
pat.PAT_MRN_ID AS PAT_MRN_ID, 
hsp.INIT_CODING_DATE AS INIT_CODING_DATE, 
ht.CPT_QUANTITY AS CPT_QUANTITY,
pat.PAT_ID
    FROM {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }}  PENC 
    join {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat  on penc.pat_id = pat.pat_id
    join {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp on penc.pat_enc_csn_id = hsp.prim_enc_csn_id
    join {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_CPT_CODES') }} ht on hsp.hsp_account_id = ht.hsp_account_id
 WHERE penc.PAT_ENC_CSN_ID in
 (
 SELECT PAT_ENC_CSN_ID from INPAT_ENCOUNTERS
 )
 and hsp.HSP_ACCOUNT_ID in
 (
 SELECT HSP_ACCOUNT_ID from UPDATED_ACCOUNTS
 )
 AND ht.CPT_CODE_DATE IS NOT NULL 
AND ht.CPT_CODE IS NOT NULL
AND ht.LINE IS NOT NULL
),

EXP_HSP_ACCT_CPT_CODES_SRC_Anchor AS
(
  SELECT 
  TO_CHAR(HB1_SQ_1.PAT_ENC_CSN_ID) AS out_PAT_ENC_CSN_ID
  ,HB1_SQ_1.PAT_MRN_ID AS MRN 
  ,TO_CHAR(HB1_SQ_1.HSP_ACCOUNT_ID) AS NativeAcctNumID
  ,HB1_SQ_1.LINE AS Cpt4Pos
  ,TO_CHAR(HB1_SQ_1.PAT_ENC_CSN_ID) AS NativeInpatientID
  --To_char(in_PAT_ENC_CSN_ID)||to_char(Cpt4Pos)
  ,TO_CHAR(HB1_SQ_1.PAT_ENC_CSN_ID)||TO_CHAR(HB1_SQ_1.LINE) AS NativeTransactionID
  ,HB1_SQ_1.CPT_CODE AS NativeCpt4ID
  ,HB1_SQ_1.CPT_CODE AS Cpt4Code
  ,HB1_SQ_1.CPT_CODE_DATE AS ProcedureDate
  ,HB1_SQ_1.CPT_PERF_PROV_ID AS NativeProviderID
  ,HB1_SQ_1.INIT_CODING_DATE AS SourceDate
  ,HB1_SQ_1.CPT_QUANTITY AS Units 
  ,'35' AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
  ,HB1_SQ_1.PRIM_ENC_CSN_ID AS out_PRIM_ENC_CSN_ID

  FROM HB1_SQ HB1_SQ_1
)
,FETCH_MRN AS 
(
    SELECT DISTINCT
        CASE WHEN MergeMRN1.New_MRN IS NOT NULL THEN LTRIM(RTRIM(MergeMRN1.New_MRN)) 
                ELSE LTRIM(RTRIM(STG_LOAD1.MRN)) END AS LKP_MRN_ID
    FROM EXP_HSP_ACCT_CPT_CODES_SRC_Anchor STG_LOAD1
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
    SELECT 
    INPATIENTS_CPT4_1.INPATIENT_CPT4_ID AS lkp_InpatientCpt4ID
    ,INPATIENTS_CPT4_1.UPDATE_KEY AS lkp_UpdateKey
    ,INPATIENTS_CPT4_1.ETL_DELETE_FLG AS lkp_EDW_DELETE_FLG
    ,INPATIENTS_CPT4_1.ETL_DELETE_DTTM AS lkp_EDW_DELETE_DTTM
    --IIF(NOT ISNULL(in_InpatientID),in_InpatientID,IIF(ISNULL(in_InpatientID) AND ISNULL(NativeInpatientID),-1,0))
    ,CASE WHEN INPATIENTS_1.INPATIENT_ID_SK  IS NOT NULL THEN INPATIENTS_1.INPATIENT_ID_SK
          WHEN INPATIENTS_1.INPATIENT_ID_SK IS NULL AND EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.out_PRIM_ENC_CSN_ID IS NULL THEN -1 
          ELSE 0 END AS out_InpatientID
    --IIF(NOT ISNULL(in_PatientID),in_PatientID,IIF(ISNULL(in_PatientID) AND ISNULL(MRN),-1,0))
    ,CASE WHEN FETCH_MAPPLET1.PATIENTID IS NOT NULL THEN FETCH_MAPPLET1.PATIENTID
          WHEN FETCH_MAPPLET1.PATIENTID IS NULL AND FETCH_MAPPLET1.MRN IS NULL THEN -1
          ELSE 0 END AS out_PatientID
    ,FETCH_MAPPLET1.MRN  AS MRN 
    ,EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.NativeAcctNumID AS NativeAcctNumID
    ,EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.Cpt4Pos AS Cpt4Pos
    ,EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.out_PRIM_ENC_CSN_ID AS NativeInpatientID
    ,EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.NativeTransactionID AS NativeTransactionID
    --IIF(NOT ISNULL(in_Cpt4ID),in_Cpt4ID,IIF(ISNULL(in_Cpt4ID) AND ISNULL(NativeCpt4ID),-1,0))
    ,CASE WHEN LookupCPT4_1.CPT4_ID_SK IS NOT NULL THEN LookupCPT4_1.CPT4_ID_SK
          WHEN LookupCPT4_1.CPT4_ID_SK IS NULL AND EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.NativeCpt4ID IS NULL THEN -1
          ELSE 0 END AS out_Cpt4ID
    ,EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.NativeCpt4ID AS NativeCpt4ID
    ,EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.Cpt4Code AS Cpt4Code 
    ,EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.ProcedureDate AS ProcedureDate
    ,TO_NUMBER(TO_CHAR(EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.ProcedureDate, 'YYYYMMDD')) AS out_ProcedureDateKey
    --IIF(NOT ISNULL(in_ProviderID),in_ProviderID,IIF(ISNULL(in_ProviderID) AND ISNULL(NativeProviderID),-1,0))
    ,CASE WHEN XWalkProvidersEpic_1.PROVIDER_ID IS NOT NULL THEN XWalkProvidersEpic_1.PROVIDER_ID
          WHEN XWalkProvidersEpic_1.PROVIDER_ID IS NULL AND EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.NativeProviderID IS NULL THEN -1
          ELSE 0 END AS out_ProviderID
    ,EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.NativeProviderID AS NativeProviderID
    ,EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.SourceDate AS SourceDate
    ,NULL AS RVU
    ,NULL AS WRVU 
    ,NULL AS CHARGEAMT 
    ,NULL AS DELETEROW
    ,EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.Units AS Units 
    --IIF(NOT ISNULL(in_CHARGE_LINE_BILLING_SYSTEM_ID),in_CHARGE_LINE_BILLING_SYSTEM_ID,IIF(ISNULL(in_CHARGE_LINE_BILLING_SYSTEM_ID) AND ISNULL(NATIVE_CHG_LINE_BILL_SYSTEM_ID),-1,0))
    ,CASE WHEN EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID IS NOT NULL THEN EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID
          WHEN EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID IS NULL AND LookupChargeLineBillSystem_1.BILLING_SYSTEM_ID IS NULL THEN '-1' 
          ELSE '0' END AS out_CHARGE_LINE_BILLING_SYSTEM_ID
    ,EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    -- INPATIENTS_1.INPATIENT_ID_SK AS out_InpatientID
    FROM EXP_HSP_ACCT_CPT_CODES_SRC_Anchor EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1
    LEFT JOIN (SELECT * FROM {{ this }}  WHERE DATA_SOURCE_NAME='EPIC' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='35') INPATIENTS_CPT4_1  
    ON INPATIENTS_CPT4_1.NATIVE_INPATIENT_ID = EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.NativeInpatientID AND INPATIENTS_CPT4_1.CPT4_POS = EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.Cpt4Pos
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER') }}  WHERE SOURCE_SYSTEM = 'EPIC') INPATIENTS_1 ON INPATIENTS_1.NATIVE_INPATIENT_ID = EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.out_PAT_ENC_CSN_ID
    LEFT JOIN FETCH_MAPPLET FETCH_MAPPLET1 ON EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.MRN = FETCH_MAPPLET1.MRN
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CPT4') }}  LookupCPT4_1 ON EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.Cpt4Code = LookupCPT4_1.Cpt4_Code 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }}  XWalkProvidersEpic_1 ON EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.NativeProviderID = XWalkProvidersEpic_1.NATIVE_PROVIDER_ID 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CHARGE_BILLING_SYSTEM') }}  LookupChargeLineBillSystem_1 ON EXP_HSP_ACCT_CPT_CODES_SRC_Anchor_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID =LookupChargeLineBillSystem_1.NATIVE_BILLING_SYSTEM_ID 

)


,INPATIENTS_CPT4_SQ AS 
(
SELECT 
    INPATIENT_CPT4_ID AS INPATIENTS_CPT4_ID
    ,NATIVE_INPATIENT_ID AS NATIVEINPATIENTID
    ,NATIVE_TRANSACTION_ID AS NATIVETRANSACTIONID
    FROM {{ this }} 
    WHERE DATA_SOURCE_NAME='EPIC' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='35' and ETL_DELETE_FLG='N'
)
,INPAT_ENCOUNTERS as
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
    --  where INST_OF_UPDATE_DTTM>=to_date('$$StartDate', 'mm/dd/yyyy hh24:mi:ss')
     --  AND INST_OF_UPDATE_DTTM<=to_date('$$EndDate', 'mm/dd/yyyy hh24:mi:ss')
    UNION
       SELECT enc.HSP_ACCOUNT_ID from 
       --$$clrmmcust_schema.CDC_PAT_ENC_HSP cr                                    -- EPIC Upgrade 7-17-2020, CR_STAT_ALTER Replacement
       --INNER JOIN 
       {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }}  enc
       --ON cr.PAT_ENC_CSN_ID = enc.PAT_ENC_CSN_ID
        --  WHERE CR_UPD_DATE>=to_date('$$StartDate', 'mm/dd/yyyy hh24:mi:ss')
         -- AND CR_UPD_DATE<=to_date('$$EndDate', 'mm/dd/yyyy hh24:mi:ss')
        UNION
    -- accountids of updated Inpatient transactions
      SELECT trans.HSP_ACCOUNT_ID FROM   {{ source('helix_analytics_de_proj_raw','RAW_HSP_TRANSACTIONS') }} trans
      INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }}  enc2
        ON trans.HSP_ACCOUNT_ID = enc2.HSP_ACCOUNT_ID
          and  INP_ADM_DATE is not null
          and HOSP_ADMSN_TIME  is not NULL
          and ADT_PATIENT_STAT_C <> 6
      --WHERE service_date >=to_date('$$StartDate', 'mm/dd/yyyy hh24:mi:ss') 
     -- AND  service_date <=to_date('$$EndDate', 'mm/dd/yyyy hh24:mi:ss')          
)
,HSP_ACCT_CPT_SQ AS 
    (SELECT DISTINCT pe.PAT_ENC_CSN_ID AS NativeInpatientD, 'D' as DeleteRecord
FROM 
-- $$clrmmcust_schema.CDC_HSP_ACCT_CPT_CODES cr                                                            -- EPIC Upgrade 7-17-2020, CR_STAT_ALTER Replacement
-- LEFT JOIN  
{{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_CPT_CODES') }} h 
-- ON h.HSP_ACCOUNT_ID=cr.HSP_ACCOUNT_ID
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }}  pe ON pe.HSP_ACCOUNT_ID=h.HSP_ACCOUNT_ID
WHERE h.HSP_ACCOUNT_ID IS NULL
UNION
 select DISTINCT  penc.pat_enc_csn_id, NULL
    FROM {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }}  PENC 
    join {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat  on penc.pat_id = pat.pat_id
    join {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp on penc.pat_enc_csn_id = hsp.prim_enc_csn_id
    join {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_CPT_CODES') }} ht on hsp.hsp_account_id = ht.hsp_account_id
 WHERE penc.PAT_ENC_CSN_ID in
 (
 SELECT PAT_ENC_CSN_ID from INPAT_ENCOUNTERS 
 )
 and hsp.HSP_ACCOUNT_ID in
 (
 SELECT HSP_ACCOUNT_ID from UPDATED_ACCOUNTS
 )
 )
 ,JNR_InpatientsCPT4_PatEnc AS 
 (
    SELECT 
    INPATIENTS_CPT4_SQ_1.INPATIENTS_CPT4_ID AS INPATIENTS_CPT4_ID
    ,HSP_ACCT_CPT_SQ_1.DeleteRecord AS DeleteRecord
    FROM INPATIENTS_CPT4_SQ INPATIENTS_CPT4_SQ_1
    JOIN HSP_ACCT_CPT_SQ HSP_ACCT_CPT_SQ_1
    ON INPATIENTS_CPT4_SQ_1.NATIVEINPATIENTID = HSP_ACCT_CPT_SQ_1.NativeInpatientD
 )
 ,JNR_ClaritySRC_InpatientCpt4 AS 
 (
    SELECT DISTINCT 
    EXP_LOOKUPS_ANCHOR_1.lkp_InpatientCpt4ID AS lkp_InpatientCpt4ID
    ,EXP_LOOKUPS_ANCHOR_1.lkp_UpdateKey AS lkp_UpdateKey
    ,EXP_LOOKUPS_ANCHOR_1.lkp_EDW_DELETE_FLG AS lkp_EDW_DELETE_FLG
    ,EXP_LOOKUPS_ANCHOR_1.lkp_EDW_DELETE_DTTM AS lkp_EDW_DELETE_DTTM
    --IIF(NOT ISNULL(in_InpatientID),in_InpatientID,IIF(ISNULL(in_InpatientID) AND ISNULL(NativeInpatientID),-1,0))
    ,EXP_LOOKUPS_ANCHOR_1.out_InpatientID AS InpatientID
    --IIF(NOT ISNULL(in_PatientID),in_PatientID,IIF(ISNULL(in_PatientID) AND ISNULL(MRN),-1,0))
    ,EXP_LOOKUPS_ANCHOR_1.out_PatientID AS PatientID
    ,EXP_LOOKUPS_ANCHOR_1.MRN  AS MRN 
    ,EXP_LOOKUPS_ANCHOR_1.NativeAcctNumID AS NativeAcctNumID
    ,EXP_LOOKUPS_ANCHOR_1.Cpt4Pos AS Cpt4Pos
    ,EXP_LOOKUPS_ANCHOR_1.NativeInpatientID AS NativeInpatientID
    ,EXP_LOOKUPS_ANCHOR_1.NativeTransactionID AS NativeTransactionID
    --IIF(NOT ISNULL(in_Cpt4ID),in_Cpt4ID,IIF(ISNULL(in_Cpt4ID) AND ISNULL(NativeCpt4ID),-1,0))
    ,EXP_LOOKUPS_ANCHOR_1.out_Cpt4ID AS Cpt4ID
    ,EXP_LOOKUPS_ANCHOR_1.NativeCpt4ID AS NativeCpt4ID
    ,EXP_LOOKUPS_ANCHOR_1.Cpt4Code AS Cpt4Code 
    ,EXP_LOOKUPS_ANCHOR_1.ProcedureDate AS ProcedureDate
    ,EXP_LOOKUPS_ANCHOR_1.out_ProcedureDateKey AS ProcedureDateKey
    --IIF(NOT ISNULL(in_ProviderID),in_ProviderID,IIF(ISNULL(in_ProviderID) AND ISNULL(NativeProviderID),-1,0))
    ,EXP_LOOKUPS_ANCHOR_1.out_ProviderID AS ProviderID
    ,EXP_LOOKUPS_ANCHOR_1.NativeProviderID AS NativeProviderID
    ,EXP_LOOKUPS_ANCHOR_1.SourceDate AS SourceDate
    ,EXP_LOOKUPS_ANCHOR_1.RVU AS RVU
    ,EXP_LOOKUPS_ANCHOR_1.WRVU AS WRVU 
    ,EXP_LOOKUPS_ANCHOR_1.DELETEROW AS DELETEROW
    ,EXP_LOOKUPS_ANCHOR_1.CHARGEAMT AS CHARGEAMT 
    ,EXP_LOOKUPS_ANCHOR_1.Units AS Units 
    --IIF(NOT ISNULL(in_CHARGE_LINE_BILLING_SYSTEM_ID),in_CHARGE_LINE_BILLING_SYSTEM_ID,IIF(ISNULL(in_CHARGE_LINE_BILLING_SYSTEM_ID) AND ISNULL(NATIVE_CHG_LINE_BILL_SYSTEM_ID),-1,0))
    ,EXP_LOOKUPS_ANCHOR_1.out_CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,EXP_LOOKUPS_ANCHOR_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
	,JOINER_1.INPATIENTS_CPT4_ID AS INPATIENTS_CPT4_ID
	,JOINER_1.DeleteRecord AS DeleteRecord
    ,CASE WHEN JOINER_1.INPATIENTS_CPT4_ID IS NOT NULL AND EXP_LOOKUPS_ANCHOR_1.lkp_InpatientCpt4ID IS NULL THEN 'Y'
          WHEN EXP_LOOKUPS_ANCHOR_1.DELETEROW IS NOT NULL THEN 'Y'
        ELSE 'N' END AS EDW_DELETE_FLG
    ,CASE WHEN JOINER_1.INPATIENTS_CPT4_ID IS NOT NULL AND EXP_LOOKUPS_ANCHOR_1.lkp_InpatientCpt4ID IS NULL THEN CURRENT_TIMESTAMP 
          WHEN EXP_LOOKUPS_ANCHOR_1.DELETEROW IS NOT NULL AND EXP_LOOKUPS_ANCHOR_1.lkp_EDW_DELETE_DTTM IS NOT NULL THEN EXP_LOOKUPS_ANCHOR_1.lkp_EDW_DELETE_DTTM
        ELSE NULL END AS EDW_DELETE_DTTM
      
    FROM EXP_LOOKUPS_ANCHOR EXP_LOOKUPS_ANCHOR_1
    FULL OUTER JOIN JNR_InpatientsCPT4_PatEnc JOINER_1 
    ON EXP_LOOKUPS_ANCHOR_1.lkp_InpatientCpt4ID = JOINER_1.INPATIENTS_CPT4_ID 
 )
 ,EXP_TRANSFORM_ANCHOR AS 
 (
    SELECT DISTINCT 
    JOINER_2.InpatientID AS InpatientID
    ,JOINER_2.PatientID AS PatientID
    ,JOINER_2.MRN AS MRN 
    ,JOINER_2.NativeAcctNumID AS NativeAcctNumID
    ,JOINER_2.Cpt4Pos AS Cpt4Pos
    ,JOINER_2.NativeInpatientID AS NativeInpatientID
    ,JOINER_2.NativeTransactionID AS NativeTransactionID
    ,JOINER_2.Cpt4ID AS Cpt4ID
    ,JOINER_2.NativeCpt4ID AS NativeCpt4ID
    ,JOINER_2.Cpt4Code AS Cpt4Code
    ,JOINER_2.ProcedureDate AS ProcedureDate
    ,JOINER_2.ProcedureDateKey AS ProcedureDateKey
    ,JOINER_2.ProviderID AS ProviderID
    ,JOINER_2.NativeProviderID AS NativeProviderID
    ,JOINER_2.SourceDate AS SourceDate
    ,JOINER_2.Units AS Units
    ,JOINER_2.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,JOINER_2.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,JOINER_2.RVU AS RVU
    ,JOINER_2.WRVU AS WRVU
    ,JOINER_2.CHARGEAMT AS CHARGEAMT
    --,JOINER_2.Units as Units
    ,JOINER_2.DELETEROW AS DELETEROW
    ,JOINER_2.EDW_DELETE_FLG AS ETL_DELETE_FLG
    ,JOINER_2.EDW_DELETE_DTTM AS EDW_DELETE_DTTM
    ,NULL AS ETL_DELETE_DTTM
    ,MD5(RTRIM(JOINER_2.InpatientID || '~' ||JOINER_2.PatientID || '~' || JOINER_2.MRN || '~' || JOINER_2.NativeAcctNumID || '~' ||     JOINER_2.Cpt4Pos || '~' || JOINER_2.NativeInpatientID || '~' || JOINER_2.NativeTransactionID || '~' || JOINER_2.Cpt4ID || '~' || JOINER_2.NativeCpt4ID || '~' ||     JOINER_2.Cpt4Code || '~' || JOINER_2.ProcedureDate || '~' ||     JOINER_2.ProviderID || '~' || JOINER_2.NativeProviderID || '~' || JOINER_2.RVU || '~' ||JOINER_2.WRVU || '~' ||JOINER_2.CHARGEAMT || '~' ||JOINER_2.Units || '~' ||JOINER_2.CHARGE_LINE_BILLING_SYSTEM_ID || '~' ||JOINER_2.NATIVE_CHG_LINE_BILL_SYSTEM_ID || '~' ||JOINER_2.DELETEROW || '~' ||JOINER_2.EDW_DELETE_FLG || '~' ||JOINER_2.EDW_DELETE_DTTM)) AS UPDATEKEY
    
    FROM JNR_ClaritySRC_InpatientCpt4 JOINER_2
 )
 ,HB1_FINAL AS 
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
    ,EXP_TRANSFORM_ANCHOR_1.ETL_DELETE_DTTM AS ETL_DELETE_DTTM
    ,EXP_TRANSFORM_ANCHOR_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,EXP_TRANSFORM_ANCHOR_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,EXP_TRANSFORM_ANCHOR_1.NativeTransactionID AS NATIVE_TRANSACTION_ID
    ,'EPIC' AS DATA_SOURCE_NAME
    ,EXP_TRANSFORM_ANCHOR_1.RVU AS RELATIVE_VALUE_UNIT
    ,EXP_TRANSFORM_ANCHOR_1.WRVU AS WORK_RELATIVE_VALUE_UNIT
    ,EXP_TRANSFORM_ANCHOR_1.CHARGEAMT AS CHARGE_AMOUNT
    ,EXP_TRANSFORM_ANCHOR_1.Units as Units
    ,NULL AS LAST_MODIFIED_DATE
FROM EXP_TRANSFORM_ANCHOR EXP_TRANSFORM_ANCHOR_1
 )
 SELECT *, {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}  FROM HB1_FINAL
 
	 
{% if is_incremental() %}
    WHERE HB1_FINAL.LAST_MODIFIED_DATE > (select 
            COALESCE(max(STG_CLINICAL_INPATIENT_CPT4_HB1.LAST_MODIFIED_DATE), '1900-01-01') 
            from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	         