--Model to load incremental data to STG_CLINICAL_INPATIENT_CPT4_PB
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_INPATIENT_CPT4_PB',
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


WITH PB_SQ AS 
(
SELECT /*+ PARALLEL(penc,8) PARALLEL(pat,8) PARALLEL(pbtx,8) PARALLEL(tdl,8) PARALLEL(eap,8)  PARALLEL(cdh,8)  PARALLEL(cr,8) */
DISTINCT
    pat.pat_id
  , pat.pat_mrn_id
  , pbtx.pat_enc_csn_id
  , pbtx.tx_id
  , tdl.tx_num
  , pbtx.cpt_code AS cpt_code
  , pbtx.service_date AS service_date
  , pbtx.billing_prov_id AS billing_prov_id
  , penc.hsp_account_id
  , pbtx.update_date AS update_date
  , CASE
            WHEN cdh.deployment_id IS NOT NULL THEN 'Delete'
            WHEN pbtx.void_date IS NOT NULL THEN 'Delete'
            ELSE NULL
        END
    AS deployment_id
  , pbtx.rvu_total
  , pbtx.rvu_work
  , pbtx.amount
  , pbtx.procedure_quantity
  , cdh.user_id
  , penc.LAST_MODIFIED_DATE
FROM 

    {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }}  penc
    JOIN 
    {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat ON penc.pat_id = pat.pat_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_ARPB_TRANSACTIONS') }} pbtx ON pbtx.pat_enc_csn_id = penc.pat_enc_csn_id
                                   AND pbtx.cpt_code IS NOT NULL
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_TDL_TRAN') }} tdl ON tdl.tx_id = pbtx.tx_id
                                 AND tdl.cpt_code IS NOT NULL
                                 AND tdl.detail_type = 1
    INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP') }} eap ON pbtx.proc_id = eap.proc_id
                                  AND eap.type_c = 1
    LEFT OUTER JOIN {{ source('helix_analytics_de_proj_raw','RAW_CONTACT_DELETE_HX') }} cdh ON cdh.id_internal = penc.pat_id
                                             AND cdh.contact_date_real = penc.pat_enc_date_real
                                             AND ini = 'EPT'
    -- LEFT JOIN $$clrmmcust_schema.CDC_PAT_ENC_HSP cr ON cr.PAT_ENC_CSN_ID = TO_CHAR(penc.pat_enc_csn_id)   -- EPIC Upgrade 7-17-2020, CR_STAT_ALTER Replacement
                                  
WHERE
--    penc.adt_arrival_time IS NOT NULL    AND   -- removed filter to process CPT4Codes. 9/9/19, Sri
-- (
--         penc.contact_date BETWEEN TO_DATE('$$StartDate', 'mm/dd/yyyy hh24:mi:ss') AND TO_DATE('$$EndDate', 'mm/dd/yyyy hh24:mi:ss')
--         OR    cr.CR_UPD_DATE BETWEEN TO_DATE('$$StartDate', 'mm/dd/yyyy hh24:mi:ss') AND TO_DATE('$$EndDate', 'mm/dd/yyyy hh24:mi:ss')
--         OR    pbtx.update_date BETWEEN TO_DATE('$$StartDate', 'mm/dd/yyyy hh24:mi:ss') AND TO_DATE('$$EndDate', 'mm/dd/yyyy hh24:mi:ss')
--         OR    cdh.instant BETWEEN TO_DATE('$$StartDate', 'mm/dd/yyyy hh24:mi:ss') AND TO_DATE('$$EndDate', 'mm/dd/yyyy hh24:mi:ss')
--     )
--     AND   
    penc.inp_adm_date IS NOT NULL
    AND   penc.hosp_admsn_time IS NOT NULL
ORDER BY
    pbtx.pat_enc_csn_id
)
,EXP_PASS_THROUGH AS 
(
    SELECT 
    PB_SQ_1.PAT_MRN_ID AS PAT_MRN_ID
     ,PB_SQ_1.SERVICE_DATE AS SERVICE_DATE
     ,PB_SQ_1.BILLING_PROV_ID AS BILLING_PROV_ID
     ,PB_SQ_1.UPDATE_DATE AS UPDATE_DATE
     ,PB_SQ_1.RVU_TOTAL AS RVU_TOTAL
     ,PB_SQ_1.RVU_WORK AS RVU_WORK
     ,PB_SQ_1.AMOUNT AS AMOUNT
     ,PB_SQ_1.PROCEDURE_QUANTITY AS PROCEDURE_QUANTITY
     ,NULL AS DELETEROW 
     ,TO_NUMBER(PB_SQ_1.TX_NUM) AS out_TX_NUM
     ,LTRIM(RTRIM(TO_CHAR(PB_SQ_1.TX_ID))) AS o_TX_ID
     ,LTRIM(RTRIM(PB_SQ_1.PAT_MRN_ID)) AS o_PAT_MRN_ID
     ,LTRIM(RTRIM(TO_CHAR(PB_SQ_1.PAT_ENC_CSN_ID))) AS o_PAT_ENC_CSN_ID
     ,LTRIM(RTRIM(PB_SQ_1.CPT_CODE)) AS o_CPT_CODE
     ,LTRIM(RTRIM(TO_CHAR(PB_SQ_1.hsp_account_id))) AS NativeAcctNumID
     ,'8' AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
     ,pb_sq_1.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE
     FROM PB_SQ PB_SQ_1
)
,FETCH_MRN AS 
(
    SELECT DISTINCT
        CASE WHEN MergeMRN1.New_MRN IS NOT NULL THEN LTRIM(RTRIM(MergeMRN1.New_MRN)) 
                ELSE LTRIM(RTRIM(STG_LOAD1.PAT_MRN_ID)) END AS LKP_MRN_ID
    FROM EXP_PASS_THROUGH STG_LOAD1
     LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_MERGE_MRN') }}  MergeMRN1 ON STG_LOAD1.PAT_MRN_ID = MergeMRN1.Old_MRN 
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
, 
     EXP_TRANSFORM_ANCHOR AS 
(
    SELECT DISTINCT
    INPATIENTS_CPT4_1.INPATIENT_CPT4_ID AS lkp_INPATENTS_CPT4_ID
    ,INPATIENTS_CPT4_1.UPDATE_KEY AS lkp_UpdateKey
    ,INPATIENTS_CPT4_1.ETL_DELETE_DTTM AS lkp_EDW_DELETE_DTTM
    -- iif(	isnull(ltrim(rtrim(PatientID)))	or 	isnull(ltrim(rtrim(Cpt4ID))) or  isnull(ltrim(rtrim(NativeAcctNumStr)))
	-- or 	isnull(ltrim(rtrim(MRN)))
	-- or	isnull(ltrim(rtrim(InpatientID))),'F','T')
     ,CASE WHEN ltrim(rtrim(FETCH_MAPPLET1.PatientID)) IS NULL OR ltrim(rtrim(LookupCPT4_1.CPT4_ID_SK)) IS NULL OR ltrim(rtrim(EXP_PASS_THROUGH_1.NativeAcctNumID)) IS NULL 
      OR ltrim(rtrim(FETCH_MAPPLET1.MRN)) IS NULL OR ltrim(rtrim(INPATIENTS_1.INPATIENT_ID_SK)) IS NULL THEN 'F' 
     ELSE 'T' END AS out_Chkdata
    --iif(not isnull(InpatientID),InpatientID,NULL)
    ,CASE WHEN INPATIENTS_1.INPATIENT_ID_SK IS NOT NULL THEN INPATIENTS_1.INPATIENT_ID_SK ELSE NULL END AS out_InpatientID
    --IIF(NOT ISNULL(NativeInpatientID), NativeInpatientID, IIF(ISNULL(NativeInpatientID),'-1','0'))
    , CASE WHEN EXP_PASS_THROUGH_1.o_PAT_ENC_CSN_ID IS NOT NULL THEN EXP_PASS_THROUGH_1.o_PAT_ENC_CSN_ID ELSE '0' END AS out_NativeInpatientID
    ,FETCH_MAPPLET1.PatientID AS PatientID
    ,FETCH_MAPPLET1.MRN AS MRN
    ,EXP_PASS_THROUGH_1.NativeAcctNumID AS NativeAcctNumStr
    ,EXP_PASS_THROUGH_1.out_TX_NUM AS Cpt4Pos
    ,EXP_PASS_THROUGH_1.o_PAT_ENC_CSN_ID AS NativeOpVisitID
    ,EXP_PASS_THROUGH_1.o_TX_ID AS NativeTransactionID
    ,LookupCPT4_1.CPT4_ID_SK AS Cpt4ID
    ,EXP_PASS_THROUGH_1.o_CPT_CODE AS NativeCpt4ID
    ,EXP_PASS_THROUGH_1.o_CPT_CODE AS Cpt4Code
    ,EXP_PASS_THROUGH_1.SERVICE_DATE AS ProcedureDate
    ,TO_NUMBER(TO_CHAR(EXP_PASS_THROUGH_1.SERVICE_DATE, 'YYYYMMDD')) AS out_ProcedureDateKey
    ,XWalkProvidersEpic_1.PROVIDER_ID AS ProviderID
    --iif(not isnull(ProviderID),ProviderID,iif(isnull(ProviderID) and isnull(NativeProviderID),-1,0))
    ,CASE WHEN XWalkProvidersEpic_1.PROVIDER_ID IS NOT NULL THEN XWalkProvidersEpic_1.PROVIDER_ID
           WHEN XWalkProvidersEpic_1.PROVIDER_ID IS NULL AND EXP_PASS_THROUGH_1.BILLING_PROV_ID IS NULL THEN -1
          ELSE 0 END AS out_ProviderID
    ,EXP_PASS_THROUGH_1.BILLING_PROV_ID AS NativeProviderID
    ,'EPIC' AS SourceSystem
    ,'$PMWorkflowRunId' AS CreateJobID
    ,'$PMWorkflowRunId' AS UpdateJobID
    ,EXP_PASS_THROUGH_1.UPDATE_DATE AS SourceDate
    ,EXP_PASS_THROUGH_1.RVU_TOTAL AS Rvu
    ,EXP_PASS_THROUGH_1.RVU_WORK AS WRvu
    ,EXP_PASS_THROUGH_1.AMOUNT AS ChargeAmt
    ,'EPIC' AS SOURCE_SYSTEM
    ,EXP_PASS_THROUGH_1.DELETEROW AS DELETEROW
    ,EXP_PASS_THROUGH_1.PROCEDURE_QUANTITY AS Units
    ,'SESSSTARTTIME' AS UpdateJobDate
    ,EXP_PASS_THROUGH_1.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
    --decode(isnull(DELETEROW),FALSE,'Y','N')
    ,CASE WHEN EXP_PASS_THROUGH_1.DELETEROW IS NOT NULL THEN 'Y' ELSE 'N' END AS EDW_DELETE_FLG
    --IIF(isnull(DELETEROW)=FALSE and isnull(lkp_EDW_DELETE_DTTM)=TRUE,CURRENT_TIMESTAMP,
    -- IIF(isnull(DELETEROW)=FALSE and isnull(lkp_EDW_DELETE_DTTM)=FALSE,lkp_EDW_DELETE_DTTM,NULL))
    ,CASE WHEN EXP_PASS_THROUGH_1.DELETEROW IS NOT NULL AND INPATIENTS_CPT4_1.ETL_DELETE_DTTM IS NULL THEN CURRENT_TIMESTAMP
          WHEN EXP_PASS_THROUGH_1.DELETEROW IS NOT NULL AND INPATIENTS_CPT4_1.ETL_DELETE_DTTM IS NOT NULL THEN INPATIENTS_CPT4_1.ETL_DELETE_DTTM
          ELSE NULL END AS EDW_DELETE_DTTM
    ,LookupChargeLineBillSystem_1.BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,'8' AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,'INFORMATICA' AS ETLProcess
    FROM EXP_PASS_THROUGH EXP_PASS_THROUGH_1
    LEFT JOIN (SELECT * FROM {{ this }}  
    WHERE DATA_SOURCE_NAME='EPIC' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='8') INPATIENTS_CPT4_1 
    ON EXP_PASS_THROUGH_1.o_TX_ID = INPATIENTS_CPT4_1.NATIVE_TRANSACTION_ID 
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER') }}  WHERE NATIVE_INPATIENT_ID IS NOT NULL) INPATIENTS_1
    ON EXP_PASS_THROUGH_1.o_PAT_ENC_CSN_ID = INPATIENTS_1.NATIVE_INPATIENT_ID 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CHARGE_BILLING_SYSTEM') }}  LookupChargeLineBillSystem_1 
    ON EXP_PASS_THROUGH_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID = LookupChargeLineBillSystem_1.NATIVE_BILLING_SYSTEM_ID 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CPT4') }}  LookupCPT4_1 ON EXP_PASS_THROUGH_1.o_CPT_CODE = LookupCPT4_1.Cpt4_Code  
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }}  XWalkProvidersEpic_1 
    ON EXP_PASS_THROUGH_1.BILLING_PROV_ID = XWalkProvidersEpic_1.NATIVE_PROVIDER_ID 
    LEFT JOIN FETCH_MAPPLET FETCH_MAPPLET1 ON EXP_PASS_THROUGH_1.PAT_MRN_ID = FETCH_MAPPLET1.MRN 
)
,PB_FINAL AS 
(
    SELECT DISTINCT

    'INPATIENT' AS ENCOUNTER_TYPE
    ,HELIX_DB_STG_DEV.STG_CLINICAL.SEQ_CPT4ID.NEXTVAL AS INPATIENT_CPT4_ID
    ,EXP_TRANSFORM_ANCHOR_1.out_InpatientID AS INPATIENT_ID
    ,EXP_TRANSFORM_ANCHOR_1.out_NativeInpatientID AS NATIVE_INPATIENT_ID
    ,EXP_TRANSFORM_ANCHOR_1.Cpt4Pos AS CPT4_POS
    ,EXP_TRANSFORM_ANCHOR_1.Cpt4ID AS CPT4_ID
    ,EXP_TRANSFORM_ANCHOR_1.NativeCpt4ID AS NATIVE_CPT4_ID
    ,EXP_TRANSFORM_ANCHOR_1.Cpt4Code AS CPT4_CODE
    ,EXP_TRANSFORM_ANCHOR_1.ProcedureDate AS PROCEDURE_DATE
    ,EXP_TRANSFORM_ANCHOR_1.ProviderID AS PROVIDER_ID
    ,EXP_TRANSFORM_ANCHOR_1.NativeProviderID AS NATIVE_PROVIDER_ID
    ,EXP_TRANSFORM_ANCHOR_1.SourceDate AS SOURCE_DATE
    ,EXP_TRANSFORM_ANCHOR_1.NativeAcctNumStr AS NATIVE_ACCT_NUM_ID
   -- ,MD5(RTRIM(EXP_TRANSFORM_ANCHOR_1.out_InpatientID || '~' ||EXP_TRANSFORM_ANCHOR_1.PatientID || '~' || EXP_TRANSFORM_ANCHOR_1.MRN || '~' || EXP_TRANSFORM_ANCHOR_1.NativeAcctNumStr || '~' ||     EXP_TRANSFORM_ANCHOR_1.Cpt4Pos || '~' || EXP_TRANSFORM_ANCHOR_1.out_NativeInpatientID || '~' || EXP_TRANSFORM_ANCHOR_1.NativeTransactionID || '~' || EXP_TRANSFORM_ANCHOR_1.Cpt4ID || '~' || EXP_TRANSFORM_ANCHOR_1.NativeCpt4ID || '~' ||     EXP_TRANSFORM_ANCHOR_1.Cpt4Code || '~' || EXP_TRANSFORM_ANCHOR_1.ProcedureDate || '~' ||     EXP_TRANSFORM_ANCHOR_1.ProviderID || '~' || EXP_TRANSFORM_ANCHOR_1.NativeProviderID || '~' || EXP_TRANSFORM_ANCHOR_1.RVU || '~' ||EXP_TRANSFORM_ANCHOR_1.WRVU || '~' ||EXP_TRANSFORM_ANCHOR_1.CHARGEAMT || '~' ||EXP_TRANSFORM_ANCHOR_1.SourceDate || '~' ||EXP_TRANSFORM_ANCHOR_1.Units || '~' ||EXP_TRANSFORM_ANCHOR_1.CHARGE_LINE_BILLING_SYSTEM_ID || '~' ||EXP_TRANSFORM_ANCHOR_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID || '~' ||EXP_TRANSFORM_ANCHOR_1.DELETEROW|| '~' ||EXP_TRANSFORM_ANCHOR_1.SOURCE_SYSTEM)) AS UPDATE_KEY
    ,MD5(RTRIM(EXP_TRANSFORM_ANCHOR_1.out_InpatientID || '~' || EXP_TRANSFORM_ANCHOR_1.PatientID || '~' ||  EXP_TRANSFORM_ANCHOR_1.MRN || '~' ||  EXP_TRANSFORM_ANCHOR_1.NativeAcctNumStr || '~' ||      EXP_TRANSFORM_ANCHOR_1.Cpt4Pos || '~' ||  EXP_TRANSFORM_ANCHOR_1.out_NativeInpatientID || '~' ||  EXP_TRANSFORM_ANCHOR_1.NativeTransactionID || '~' ||  EXP_TRANSFORM_ANCHOR_1.Cpt4ID || '~' ||  EXP_TRANSFORM_ANCHOR_1.NativeCpt4ID || '~' ||      EXP_TRANSFORM_ANCHOR_1.Cpt4Code || '~' ||  EXP_TRANSFORM_ANCHOR_1.ProcedureDate || '~' ||      EXP_TRANSFORM_ANCHOR_1.ProviderID || '~' ||  EXP_TRANSFORM_ANCHOR_1.NativeProviderID || '~' || EXP_TRANSFORM_ANCHOR_1.SOURCE_SYSTEM|| '~' ||  EXP_TRANSFORM_ANCHOR_1.RVU || '~' || EXP_TRANSFORM_ANCHOR_1.WRVU || '~' || EXP_TRANSFORM_ANCHOR_1.CHARGEAMT || '~' || EXP_TRANSFORM_ANCHOR_1.Units || '~' || EXP_TRANSFORM_ANCHOR_1.EDW_DELETE_FLG|| '~' || EXP_TRANSFORM_ANCHOR_1.EDW_DELETE_DTTM|| '~' || EXP_TRANSFORM_ANCHOR_1.CHARGE_LINE_BILLING_SYSTEM_ID || '~' || EXP_TRANSFORM_ANCHOR_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID || '~' || EXP_TRANSFORM_ANCHOR_1.out_NativeInpatientID)) AS UPDATE_KEY
    ,EXP_TRANSFORM_ANCHOR_1.EDW_DELETE_FLG AS ETL_DELETE_FLG
    ,EXP_TRANSFORM_ANCHOR_1.EDW_DELETE_DTTM AS ETL_DELETE_DTTM
    ,EXP_TRANSFORM_ANCHOR_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,EXP_TRANSFORM_ANCHOR_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,EXP_TRANSFORM_ANCHOR_1.NativeTransactionID AS NATIVE_TRANSACTION_ID
    ,'EPIC' AS DATA_SOURCE_NAME
    ,EXP_TRANSFORM_ANCHOR_1.RVU AS RELATIVE_VALUE_UNIT
    ,EXP_TRANSFORM_ANCHOR_1.WRVU AS WORK_RELATIVE_VALUE_UNIT
    ,EXP_TRANSFORM_ANCHOR_1.CHARGEAMT AS CHARGE_AMOUNT
    ,EXP_TRANSFORM_ANCHOR_1.Units AS Units
    ,EXP_TRANSFORM_ANCHOR_1.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
    FROM EXP_TRANSFORM_ANCHOR EXP_TRANSFORM_ANCHOR_1
)

SELECT *, {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}  FROM PB_FINAL

{% if is_incremental() %}
    WHERE PB_FINAL.LAST_MODIFIED_DATE > (select 
            COALESCE(max(STG_CLINICAL_INPATIENT_CPT4_PB.LAST_MODIFIED_DATE), '1900-01-01') 
            from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	         