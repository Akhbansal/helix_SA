--Model to load incremental data from STG_CLINICAL_ERVISITS_CPT4
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_ERVISITS_CPT4',
    unique_key=['NATIVE_ER_VISIT_ID','CPT4_POS','CPT4_ID','CPT4_CODE'],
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
 
WITH ERVISITS_CPT4_SQ AS 
(
    SELECT Distinct PBTX.PAT_ENC_CSN_ID
    , PBTX.TX_ID
    , tdl.TX_NUM
    , PBTX.CPT_CODE AS CPT_CODE
    , PBTX.SERVICE_DATE AS SERVICE_DATE
    , PBTX.BILLING_PROV_ID AS BILLING_PROV_ID
    , PENC.HSP_ACCOUNT_ID
    , PBTX.UPDATE_DATE AS UPDATE_DATE
    ,CASE WHEN CDH.DEPLOYMENT_ID IS NOT NULL THEN 'Delete'
    WHEN PBTX.VOID_DATE IS NOT NULL THEN 'Delete'
    ELSE NULL END AS DEPLOYMENT_ID
	,PENC.LAST_MODIFIED_DATE
    FROM {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} PENC 
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_ARPB_TRANSACTIONS') }} PBTX ON PBTX.PAT_ENC_CSN_ID=penc.PAT_ENC_CSN_ID and PBTX.CPT_CODE IS NOT NULL
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_TDL_TRAN') }} tdl ON tdl.TX_ID=PBTX.TX_ID AND tdl.CPT_CODE IS NOT NULL AND tdl.DETAIL_TYPE=1

    INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP') }} EAP ON PBTX.PROC_ID = EAP.PROC_ID AND EAP.TYPE_C =1
    LEFT OUTER JOIN {{ source('helix_analytics_de_proj_raw','RAW_CONTACT_DELETE_HX') }} CDH ON  CDH.ID_INTERNAL=PENC.PAT_ID AND CDH.CONTACT_DATE_REAL=PENC.PAT_ENC_DATE_REAL AND INI='EPT'
    -- LEFT JOIN $$clrmmcust_schema.CDC_PAT_ENC_HSP cr ON cr.PAT_ENC_CSN_ID = to_char(penc.PAT_ENC_CSN_ID)     -- EPIC Upgrade 7-17-2020, CR_STAT_ALTER Replacement
    LEFT JOIN
    (  select  pat_ev.pat_enc_csn_id,   ev.EVENT_DEPT_ID,ev.event_id,ev.line,ev.event_time,
    rank() over (partition by  pat_ev.pat_enc_csn_id order by pat_ev.pat_enc_csn_id, line ) as Rank
    FROM {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_PAT_INFO') }} pat_ev
    inner join {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_EVENT_INFO') }} ev on pat_ev.event_id = ev.event_id
    where event_type = 50 -- 'Patient arrived in ED'
    and event_status_c is null -- active records
    ) arv on penc.pat_enc_csn_id = arv.pat_enc_csn_id and arv.Rank = 1
    WHERE 
    (
    penc.EMER_ADM_DATE  IS NOT NULL 
    OR 
    (
    penc.ADT_ARRIVAL_TIME is not null
    and 
    arv.EVENT_TIME is not null
    )
    )
     --AND PENC.HSP_ACCOUNT_ID = 1300242885
    --AND PBTX.BILLING_PROV_ID = '5711'
    --AND PBTX.CPT_CODE = '99253'
)
--SELECT * FROM ERVISITS_CPT4_SQ 
--FETCH FIRST 10 ROWS ONLY
,EXPTRANS_CPT4 AS 
(
    SELECT DISTINCT 
    ERVISITS_CPT4_SQ1.TX_NUM AS CPT4POS
    ,TO_CHAR(TO_NUMBER(ERVISITS_CPT4_SQ1.PAT_ENC_CSN_ID)) AS NativeErVisitID
    ,ERVISITS_CPT4_SQ1.CPT_CODE AS CPT4CODE 
    ,ERVISITS_CPT4_SQ1.SERVICE_DATE AS PROCEDUREDATE
    ,ERVISITS_CPT4_SQ1.BILLING_PROV_ID AS NativeProviderID
    ,ERVISITS_CPT4_SQ1.UPDATE_DATE AS SourceDate
    ,TO_CHAR(TO_NUMBER(ERVISITS_CPT4_SQ1.HSP_ACCOUNT_ID)) AS NativeAcctNumID
    ,TO_CHAR(TO_NUMBER(ERVISITS_CPT4_SQ1.TX_ID)) AS NativeTransactionID
   
    ,ERVISITS_CPT4_SQ1.DEPLOYMENT_ID AS DELETE_ROW
    ,'8' AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
	, ERVISITS_CPT4_SQ1.LAST_MODIFIED_DATE
    FROM ERVISITS_CPT4_SQ ERVISITS_CPT4_SQ1
)

,RTRTRANS_CPT4 AS 
(
    SELECT 
    ErVisitsCpt41.Er_Visit_Cpt4_ID AS lkp_ErVisitCpt4ID
    ,ErVisitsCpt41.Update_Key AS lkp_UpdateKey
    ,ErVisits1.ER_VISIT_ID_SK AS ErVisitID
    ,EXPTRANS_CPT41.Cpt4Pos AS Cpt4Pos
    ,EXPTRANS_CPT41.NativeErVisitID AS NativeErVisitID
    ,Archived_ErVisits.NATIVE_ER_VISIT_ID AS Ar_NativeErVisitID
    ,LookupCPT41.CPT4_ID_SK AS Cpt4ID
    ,EXPTRANS_CPT41.Cpt4Code AS Cpt4Code
    ,EXPTRANS_CPT41.ProcedureDate AS ProcedureDate
    ,XWalkProvidersEpic1.XWALK_PROVIDERS_EPIC_ID AS ProviderId
    ,EXPTRANS_CPT41.NativeProviderID AS NativeProviderID
    ,'$PMWorkflowRunId' AS o_WorkflowRunId
    ,EXPTRANS_CPT41.SourceDate AS SourceDate
    ,EXPTRANS_CPT41.NativeAcctNumID AS NativeAcctNumID
    ,'SESSSTARTTIME' AS o_Sess_Starttime
    ,'INFORMATICA' AS o_EtlProcess
 --   ,MD5(RTRIM(ErVisits1.ER_VISIT_ID_SK || '~' ||EXPTRANS_CPT41.Cpt4Pos || '~' ||EXPTRANS_CPT41.NativeErVisitID 
 --   || '~' ||EXPTRANS_CPT41.ProcedureDate || '~' ||EXPTRANS_CPT41.NativeProviderID || '~' ||EXPTRANS_CPT41.NativeAcctNumID 
 --   || '~' ||EXPTRANS_CPT41.NativeTransactionID || '~' ||XWalkProvidersEpic1.XWALK_PROVIDERS_EPIC_ID 
 --   || '~' ||LookupCPT41.CPT4_ID_SK,'~')) AS o_UPDATEKEY
    ,'EPIC' AS o_SourceSystem_Epic
    ,LookupChargeLineBillSystem1.BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,EXPTRANS_CPT41.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,EXPTRANS_CPT41.NativeTransactionID AS NativeTransactionID
    ,EXPTRANS_CPT41.DELETE_ROW AS DELETE_ROW
	,EXPTRANS_CPT41.LAST_MODIFIED_DATE
    ,ErVisitsCpt41.ETL_DELETE_DTTM AS lkp_ETL_DELETE_DTTM 
    ,CASE WHEN ErVisitsCpt41.ETL_DELETE_DTTM IS NULL AND
            (EXPTRANS_CPT41.DELETE_ROW  IS NOT NULL  OR 
                (Archived_ErVisits.NATIVE_ER_VISIT_ID is not null and ErVisits1.ER_VISIT_ID_SK  IS NULL))
                THEN CURRENT_TIMESTAMP 
         WHEN ErVisitsCpt41.ETL_DELETE_DTTM IS NOT NULL AND (EXPTRANS_CPT41.DELETE_ROW  IS NOT NULL 
         OR (Archived_ErVisits.NATIVE_ER_VISIT_ID is not null and ErVisits1.ER_VISIT_ID_SK IS NULL))
         THEN ErVisitsCpt41.ETL_DELETE_DTTM ELSE NULL END AS  ETL_DELETE_DTTM
	,CASE WHEN EXPTRANS_CPT41.DELETE_ROW  IS NOT NULL OR (Archived_ErVisits.NATIVE_ER_VISIT_ID is not null and ErVisits1.ER_VISIT_ID_SK IS NULL)
         THEN 'Y' ELSE 'N' END AS ETL_DELETE_FLAG

    FROM EXPTRANS_CPT4 EXPTRANS_CPT41
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_stg','STG_CLINICAL_ERVISITS_CPT4') }} WHERE DATA_SOURCE_NAME='EPIC')ErVisitsCpt41 ON EXPTRANS_CPT41.NativeTransactionID = ErVisitsCpt41.NATIVE_TRANSACTION_ID
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} WHERE DATA_SOURCE_NAME='CLARITY')ErVisits1 ON EXPTRANS_CPT41.NativeErVisitID = ErVisits1.Native_Er_Visit_ID 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CPT4') }} LookupCPT41 ON EXPTRANS_CPT41.Cpt4Code = LookupCPT41.CPT4_CODE
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }} XWalkProvidersEpic1 ON EXPTRANS_CPT41.NativeProviderID = XWalkProvidersEpic1.NATIVE_PROVIDER_ID 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CHARGE_BILLING_SYSTEM') }} LookupChargeLineBillSystem1 ON EXPTRANS_CPT41.NATIVE_CHG_LINE_BILL_SYSTEM_ID = LookupChargeLineBillSystem1.NATIVE_BILLING_SYSTEM_ID 
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} WHERE NATIVE_ACCOUNT_NUMBER_ID<>NATIVE_ER_VISIT_ID)Archived_ErVisits ON EXPTRANS_CPT41.NativeErVisitID = Archived_ErVisits.Native_Er_Visit_ID 
)

,FINAL_CPT4 AS 
(
    SELECT DISTINCT 
    RTRTRANS_CPT41.ErVisitID AS ErVisitID
    ,RTRTRANS_CPT41.Cpt4Pos AS Cpt4Pos
    ,RTRTRANS_CPT41.NativeErVisitID AS NativeErVisitID
    ,RTRTRANS_CPT41.Ar_NativeErVisitID AS Ar_NativeErVisitID
    ,RTRTRANS_CPT41.Cpt4ID AS Cpt4ID
    ,RTRTRANS_CPT41.Cpt4Code AS NativeCpt4Code
	,RTRTRANS_CPT41.Cpt4Code AS Cpt4Code
    ,RTRTRANS_CPT41.ProcedureDate AS ProcedureDate
    ,RTRTRANS_CPT41.ProviderId AS ProviderId
    ,RTRTRANS_CPT41.NativeProviderID AS NativeProviderID
    ,RTRTRANS_CPT41.SourceDate AS SourceDate
    ,RTRTRANS_CPT41.NativeAcctNumID AS NativeAcctNumID
    --,RTRTRANS_CPT41.UPDATEKEY AS UPDATEKEY
    ,RTRTRANS_CPT41.o_SourceSystem_Epic AS SourceSystem
    ,RTRTRANS_CPT41.NativeTransactionID AS NativeTransactionID
    ,RTRTRANS_CPT41.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,RTRTRANS_CPT41.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,RTRTRANS_CPT41.ETL_DELETE_FLAG AS ETL_DELETE_FLG
    ,RTRTRANS_CPT41.ETL_DELETE_DTTM AS ETL_DELETE_DTTM   
    ,MD5(RTRIM(RTRTRANS_CPT41.ErVisitID|| '~' ||RTRTRANS_CPT41.Cpt4Pos|| '~' ||RTRTRANS_CPT41.NativeErVisitID || '~' ||RTRTRANS_CPT41.Cpt4Code    || '~' ||RTRTRANS_CPT41.ProcedureDate  || '~' ||RTRTRANS_CPT41.NativeProviderID|| '~' ||RTRTRANS_CPT41.NativeAcctNumID|| '~' ||RTRTRANS_CPT41.NativeTransactionID|| '~' ||RTRTRANS_CPT41.ProviderId   || '~' ||RTRTRANS_CPT41.CPT4ID|| '~' ||RTRTRANS_CPT41.Ar_NativeErVisitID|| '~' ||RTRTRANS_CPT41.NATIVE_CHG_LINE_BILL_SYSTEM_ID|| '~' ||RTRTRANS_CPT41.CHARGE_LINE_BILLING_SYSTEM_ID|| '~' ||RTRTRANS_CPT41.ETL_DELETE_FLAG|| '~' ||RTRTRANS_CPT41.ETL_DELETE_DTTM || '~' ||RTRTRANS_CPT41.ETL_DELETE_DTTM || '~' ||RTRTRANS_CPT41.ETL_DELETE_DTTM,'~')) AS UPDATEKEY     
	,LAST_MODIFIED_DATE
    FROM RTRTRANS_CPT4 RTRTRANS_CPT41
)
SELECT 'ER_VISITS' as ENCOUNTER_TYPE ,
     HELIX_DB_STG_DEV.STG_CLINICAL.SEQ_CPT4ID.NEXTVAL AS ER_VISIT_CPT4_ID,
	 ERVISITID AS ER_VISIT_ID,
	 NATIVEERVISITID AS NATIVE_ER_VISIT_ID,
	 CPT4POS AS CPT4_POS,
	 CPT4ID AS CPT4_ID,
	 NativeCpt4Code as NATIVE_CPT4_ID,
	 CPT4CODE AS CPT4_CODE,
	 PROCEDUREDATE AS PROCEDURE_DATE,
	 PROVIDERID AS PROVIDER_ID,
	 NATIVEPROVIDERID AS NATIVE_PROVIDER_ID,
	 SOURCEDATE AS SOURCE_DATE,
	 NATIVEACCTNUMID AS NATIVE_ACCT_NUM_ID,
	 UPDATEKEY AS UPDATE_KEY ,
	 ETL_DELETE_FLG AS ETL_DELETE_FLG,
    ETL_DELETE_DTTM AS ETL_DELETE_DTTM,
	 CHARGE_LINE_BILLING_SYSTEM_ID,
	 NATIVE_CHG_LINE_BILL_SYSTEM_ID,
	 NativeTransactionID as NATIVE_TRANSACTION_ID,
	 'EPIC' AS DATA_SOURCE_NAME,
    LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
	
	FROM FINAL_CPT4
	
{% if is_incremental() %}
    WHERE FINAL_CPT4.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLINICAL_ERVISITS_CPT4.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	 	