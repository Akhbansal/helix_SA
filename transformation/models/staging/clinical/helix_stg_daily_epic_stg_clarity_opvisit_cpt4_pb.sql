--Model to load incremental data to STG_CLINICAL_OPVISIT_CPT4_PB
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_OPVISITS_CPT4_PB',
    unique_key=['NATIVE_OP_VISIT_ID','CPT4_POS','CPT4_ID','CPT4_CODE'],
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

    WITH PB AS 
    (
        SELECT /*+ PARALLEL(penc,8) PARALLEL(pbtx,8) PARALLEL(pat,8) PARALLEL(a,8) PARALLEL(hsp,8) PARALLEL(ap,8) PARALLEL(lu,8) */
        pat.pat_mrn_id AS pat_mrn_id
    , pat.pat_id AS pat_id
    , penc.pat_enc_csn_id AS pat_enc_csn_id
    , pbtx.tx_id AS tx_id
    , pbtx.cpt_code AS cpt_code
    , pbtx.service_date AS service_date
    , pbtx.billing_prov_id AS billing_prov_id
    , pbtx.update_date AS update_date
    , pbtx.rvu_total AS rvu_total
    , pbtx.rvu_work AS rvu_work
    , pbtx.amount AS amount
    , pbtx.procedure_quantity AS procedure_quantity
    , case when void_date is not null then 'delete'
            else null end   AS deployment_id
    , penc.hsp_account_id
    , penc.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
    
    FROM
         {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }}   penc
        INNER JOIN  {{ source('helix_analytics_de_proj_raw','RAW_ARPB_TRANSACTIONS') }}  pbtx ON penc.pat_enc_csn_id = pbtx.pat_enc_csn_id
                                            AND pbtx.cpt_code IS NOT NULL
        LEFT OUTER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }}  pat ON penc.pat_id = pat.pat_id
        --LEFT JOIN f_sched_appt a ON a.pat_enc_csn_id = penc.pat_enc_csn_id
    -- LEFT JOIN hsp_account hsp ON hsp.hsp_account_id = penc.hsp_account_id
    --  LEFT JOIN zc_appt_status ap ON ap.appt_status_c = penc.appt_status_c
    --  LEFT JOIN hsp_acct_last_update lu ON lu.hsp_account_id = hsp.hsp_account_id
    -- WHERE 
    -- PAT.PAT_ID in ('Z529188')
    -- AND pbtx.update_date > TO_DATE('01/01/2025','mm/dd/yyyy')   
    -- (
        --    penc.update_date BETWEEN NVL(TO_DATE('$$HistoricalStartDate','YYYYMMDD'),TO_DATE('$$Max_Rundate','YYYYMMDD')) - $$LagDays AND NVL(TO_DATE('$$HistoricalEndDate','YYYYMMDD'),TO_DATE('$$FutureDummyDate','YYYYMMDD'))
        --    OR    pbtx.update_date BETWEEN NVL(TO_DATE('$$HistoricalStartDate','YYYYMMDD'),TO_DATE('$$Max_Rundate','YYYYMMDD')) - $$LagDays AND NVL(TO_DATE('$$HistoricalEndDate','YYYYMMDD'),TO_DATE('$$FutureDummyDate','YYYYMMDD'))
        --    OR    lu.inst_of_update_dttm BETWEEN NVL(TO_DATE('$$HistoricalStartDate','YYYYMMDD'),TO_DATE('$$Max_Rundate','YYYYMMDD')) - $$LagDays AND NVL(TO_DATE('$$HistoricalEndDate','YYYYMMDD'),TO_DATE('$$FutureDummyDate','YYYYMMDD'))
        --    OR    a.update_date BETWEEN NVL(TO_DATE('$$HistoricalStartDate','YYYYMMDD'),TO_DATE('$$Max_Rundate','YYYYMMDD')) - $$LagDays AND NVL(TO_DATE('$$HistoricalEndDate','YYYYMMDD'),TO_DATE('$$FutureDummyDate','YYYYMMDD'))
        --)
    ),
    FETCH_PB_MRN AS 
        (
            SELECT 
                CASE WHEN MergeMRN1.New_MRN IS NOT NULL THEN LTRIM(RTRIM(MergeMRN1.New_MRN)) 
                    ELSE LTRIM(RTRIM(PB1.PAT_MRN_ID)) END AS LKP_MRN_ID
            FROM PB PB1
            LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_MERGE_MRN') }}  MergeMRN1 ON PB1.PAT_MRN_ID = MergeMRN1.Old_MRN 
        ),
    FETCH_PB_MAPPLET AS 
        (
            SELECT 
            Patients1.PATIENT_ID AS PatientID
            ,Patients1.DATE_OF_BIRTH AS DOB
            ,Patients1.MRN AS MRN 
            FROM FETCH_PB_MRN FETCH_MRN1
            LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT') }}  Patients1 ON FETCH_MRN1.LKP_MRN_ID = Patients1.MRN
        ),
    EXP_PB AS 
    (
        SELECT 
        'PK' AS OPVISITCPT4ID
        ,OpVisits1.OP_VISIT_ID AS OPVISITID
        ,FETCH_PB_MAPPLET1.PatientID as PATIENTID
        ,FETCH_PB_MAPPLET1.MRN as MRN 
        ,to_char(to_number(PB1.HSP_ACCOUNT_ID)) AS NATIVEACCTNUMSTR
        ,NULL AS CPT4POS
        ,to_char(to_number(PB1.PAT_ENC_CSN_ID)) AS NATIVEOPVISITID
        ,to_char(to_number(PB1.TX_ID)) AS NATIVETRANSACTIONID
        ,LookupCPT41.CPT4_ID_SK AS CPT4ID 
        ,LTRIM(RTRIM(PB1.CPT_CODE)) AS NATIVECPT4ID
        ,PB1.CPT_CODE AS CPT4CODE
        ,PB1.SERVICE_DATE AS PROCEDUREDATE
        ,XWalkProvidersEpic1.Provider_Id AS PROVIDERID 
        ,PB1.BILLING_PROV_ID as NATIVEPROVIDERID
        ,'EPIC' AS SOURCESYSTEM
        ,'$PMWorkflowRunId' AS CREATEJOBID
        ,'$PMWorkflowRunId' AS UPDATEJOBID
        ,PB1.UPDATE_DATE AS SOURCEDATE
        ,PB1.RVU_TOTAL AS RVU
        ,PB1.RVU_WORK AS WRVU 
        ,PB1.AMOUNT AS CHARGEAMT
        ,PB1.PROCEDURE_QUANTITY AS UNITS 
        --,SESSSTARTTIME AS UPDATEJOBDATE
        ,NULL AS UPDATEJOBDATE
        ,PB1.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
    --    ,'MD5' AS UPDATEKEY
        -- ,STANDARD_HASH(RTRIM(OpVisits1.OPVISITID || '~' ||FETCH_PB_MAPPLET1.PATIENTID || '~' ||FETCH_PB_MAPPLET1.MRN || '~' ||to_char(to_number(PB1.HSP_ACCOUNT_ID)) || '~' ||
        -- NULL || '~' ||to_char(to_number(PB1.PAT_ENC_CSN_ID)) || '~' ||to_char(to_number(PB1.TX_ID)) || '~' ||TDL.CPT4ID || '~' ||TDL.NATIVECPT4ID || '~' ||TDL.CPT4CODE || '~' ||TDL.PROCEDUREDATE || '~' ||TDL.PROVIDERID || '~' ||TDL.NATIVEPROVIDERID || '~' ||TDL.SOURCESYSTEM || '~' ||TDL.CREATEJOBID || '~' ||TDL.UPDATEJOBID || '~' ||TDL.SOURCEDATE || '~' ||TDL.RVU || '~' ||TDL.WRVU || '~' ||TDL.UNITS || '~' ||TDL.UPDATEJOBDATE || '~' ||TDL.CHARGE_LINE_BILLING_SYSTEM_ID || '~' ||TDL.NATIVE_CHG_LINE_BILL_SYSTEM_ID || '~' ||TDL.ETL_DELETE_FLG || '~' ||TDL.ETL_DELETE_DTTM ),'MD5') AS UPDATEKEY  
        ,CASE WHEN PB1.deployment_id IS NOT NULL THEN 'Y' ELSE 'N' END AS ETL_DELETE_FLG    
        ,CASE WHEN PB1.deployment_id IS NOT NULL AND OpVisitsCpt41.ETL_DELETE_DTTM IS NULL THEN CURRENT_TIMESTAMP
            WHEN PB1.deployment_id IS NULL AND OpVisitsCpt41.ETL_DELETE_DTTM IS NOT NULL THEN OpVisitsCpt41.ETL_DELETE_DTTM
            ELSE NULL END AS ETL_DELETE_DTTM
        ,BillSystem.BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
        ,'8' AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
        FROM PB PB1 
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','FACT_OUTPATIENT_ENCOUNTER') }}  OpVisits1 
        ON to_char(to_number(PB1.PAT_ENC_CSN_ID)) = OpVisits1.NATIVE_OP_VISIT_ID
        LEFT JOIN FETCH_PB_MAPPLET FETCH_PB_MAPPLET1 ON PB1.PAT_MRN_ID = FETCH_PB_MAPPLET1.MRN
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CHARGE_BILLING_SYSTEM') }}   BillSystem ON BillSystem.NATIVE_BILLING_SYSTEM_ID = '8'
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CPT4') }}  LookupCPT41 ON LTRIM(RTRIM(PB1.CPT_CODE)) = LookupCPT41.Cpt4_Code   
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }}   XWalkProvidersEpic1 
        ON PB1.BILLING_PROV_ID = XWalkProvidersEpic1.Native_Provider_Id 
        LEFT JOIN (SELECT * FROM  {{ this }}   
        WHERE DATA_SOURCE_NAME='EPIC' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='8'
        )  OpVisitsCpt41 ON to_char(to_number(PB1.PAT_ENC_CSN_ID)) = OpVisitsCpt41.Native_Transaction_ID 
        
    ),
    PB_COLS AS
    (
        SELECT 
        EXP_PB.OpVisitCpt4ID AS OpVisitCpt4ID
        --,EXP_PB.LKP_OpVisitCpt4ID AS LKP_OpVisitCpt4ID
        ,EXP_PB.OPVISITID AS OPVISITID
        ,EXP_PB.PATIENTID AS PATIENTID
        ,EXP_PB.MRN AS MRN
        ,EXP_PB.NATIVEACCTNUMSTR AS NATIVEACCTNUMSTR
        ,EXP_PB.CPT4POS AS CPT4POS
        ,EXP_PB.NATIVEOPVISITID AS NATIVEOPVISITID
        ,EXP_PB.NATIVETRANSACTIONID AS NATIVETRANSACTIONID
        ,EXP_PB.CPT4ID AS CPT4ID
        ,EXP_PB.NATIVECPT4ID AS NATIVECPT4ID
        ,EXP_PB.CPT4CODE AS CPT4CODE
        ,EXP_PB.PROCEDUREDATE AS PROCEDUREDATE
        ,EXP_PB.PROVIDERID AS PROVIDERID
        ,EXP_PB.NATIVEPROVIDERID AS NATIVEPROVIDERID
        ,EXP_PB.SOURCESYSTEM AS SOURCESYSTEM
        ,EXP_PB.CREATEJOBID AS CREATEJOBID
        ,EXP_PB.UPDATEJOBID AS UPDATEJOBID
        ,EXP_PB.SOURCEDATE AS SOURCEDATE
        ,EXP_PB.RVU AS RVU
        ,EXP_PB.WRVU AS WRVU
        ,EXP_PB.CHARGEAMT AS CHARGEAMT
        ,EXP_PB.UNITS AS UNITS
        ,EXP_PB.UPDATEJOBDATE AS UPDATEJOBDATE
        ,MD5(RTRIM(EXP_PB.OpVisitCpt4ID || '~' ||EXP_PB.OPVISITID || '~' ||EXP_PB.PATIENTID || '~' ||EXP_PB.NATIVEACCTNUMSTR || '~' ||EXP_PB.CPT4POS || '~' ||EXP_PB.NATIVEOPVISITID || '~' ||EXP_PB.NATIVETRANSACTIONID || '~' ||EXP_PB.CPT4ID || '~' ||EXP_PB.NATIVECPT4ID || '~' ||EXP_PB.CPT4CODE || '~' ||EXP_PB.PROCEDUREDATE || '~' ||EXP_PB.PROVIDERID || '~' ||EXP_PB.NATIVEPROVIDERID || '~' ||EXP_PB.SOURCESYSTEM || '~' ||EXP_PB.CREATEJOBID || '~' ||EXP_PB.UPDATEJOBID || '~' ||EXP_PB.SOURCEDATE || '~' ||EXP_PB.RVU || '~' ||EXP_PB.WRVU || '~' ||EXP_PB.UNITS || '~' ||EXP_PB.UPDATEJOBDATE || '~' ||EXP_PB.CHARGE_LINE_BILLING_SYSTEM_ID || '~' ||EXP_PB.NATIVE_CHG_LINE_BILL_SYSTEM_ID || '~' ||EXP_PB.ETL_DELETE_FLG || '~' ||EXP_PB.ETL_DELETE_DTTM )) AS UPDATEKEY
        ,EXP_PB.ETL_DELETE_FLG AS ETL_DELETE_FLG
        ,EXP_PB.ETL_DELETE_DTTM AS ETL_DELETE_DTTM
        ,EXP_PB.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
        ,EXP_PB.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
        ,EXP_PB.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
        FROM EXP_PB
        ),
        FINAL_PB AS 
        (
        SELECT DISTINCT 
        'OUTPATIENT' AS ENCOUNTER_TYPE
        ,HELIX_DB_STG_DEV.STG_CLINICAL.SEQ_CPT4ID.NEXTVAL AS OP_VISIT_CPT4_ID
        ,PB_COLS_1.OPVISITID AS OP_VISIT_ID
        ,PB_COLS_1.NATIVEOPVISITID AS NATIVE_OP_VISIT_ID
        ,PB_COLS_1.Cpt4Pos AS CPT4_POS
        ,PB_COLS_1.Cpt4ID AS CPT4_ID
        ,PB_COLS_1.NativeCpt4ID AS NATIVE_CPT4_ID
        ,PB_COLS_1.Cpt4Code AS CPT4_CODE
        ,PB_COLS_1.ProcedureDate AS PROCEDURE_DATE
        ,PB_COLS_1.ProviderID AS PROVIDER_ID
        ,PB_COLS_1.NativeProviderID AS NATIVE_PROVIDER_ID
        ,PB_COLS_1.SourceDate AS SOURCE_DATE
        ,PB_COLS_1.NATIVEACCTNUMSTR AS NATIVE_ACCT_NUM_ID
        ,PB_COLS_1.UPDATEKEY AS UPDATE_KEY
        ,PB_COLS_1.ETL_DELETE_FLG AS ETL_DELETE_FLG
        ,PB_COLS_1.ETL_DELETE_DTTM AS ETL_DELETE_DTTM
        ,PB_COLS_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
        ,PB_COLS_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
        ,PB_COLS_1.NativeTransactionID AS NATIVE_TRANSACTION_ID
        ,'EPIC' AS DATA_SOURCE_NAME
        ,PB_COLS_1.RVU AS RELATIVE_VALUE_UNIT
        ,PB_COLS_1.WRVU AS WORK_RELATIVE_VALUE_UNIT
        ,PB_COLS_1.CHARGEAMT AS CHARGE_AMOUNT
        ,PB_COLS_1.UNITS AS UNITS
        ,PB_COLS_1.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
        FROM PB_COLS PB_COLS_1

        )
        SELECT *, {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }} FROM FINAL_PB
        
{% if is_incremental() %}
    WHERE FINAL_PB.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLINICAL_OPVISITS_CPT4_PB.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	 
