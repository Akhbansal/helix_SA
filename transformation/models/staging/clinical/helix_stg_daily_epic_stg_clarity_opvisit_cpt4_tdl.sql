--Model to load incremental data to STG_CLINICAL_OPVISIT_CPT4_TDL
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_OPVISITS_CPT4_TDL',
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

WITH BASE_TDL AS
        (
            SELECT /*+ PARALLEL(penc,8) PARALLEL(pbtx,8) PARALLEL(pat,8) PARALLEL(a,8) PARALLEL(hsp,8) PARALLEL(ap,8) PARALLEL(lu,8) */
            pat.pat_mrn_id AS pat_mrn_id
        , pat.pat_id AS pat_id
        , penc.pat_enc_csn_id AS pat_enc_csn_id
        , tdl.tdl_id AS tdl_id
        , tdl.cpt_code AS cpt_code
        , tdl.orig_service_date AS orig_service_date
        , tdl.billing_provider_id AS billing_provider_id
        , penc.update_date AS update_date
        , tdl.rvu_overhead AS rvu_overhead
        , tdl.rvu_work AS rvu_work
        , tdl.active_ar_amount AS active_ar_amount
        , tdl.procedure_quantity AS procedure_quantity
        , case when void_user_id is not null then 'delete'
                else null end   AS DELETEROW
        , penc.hsp_account_id 
        , penc.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
        FROM
            {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }}   penc
            INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_TDL_TRAN') }}   tdl ON penc.pat_enc_csn_id = tdl.pat_enc_csn_id
                                                AND tdl.cpt_code IS NOT NULL
            LEFT OUTER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }}  pat ON penc.pat_id = pat.pat_id
            --LEFT JOIN f_sched_appt a ON a.pat_enc_csn_id = penc.pat_enc_csn_id
        -- LEFT JOIN CLARITY.hsp_account hsp ON hsp.hsp_account_id = penc.hsp_account_id
            --LEFT JOIN hsp_acct_last_update lu ON lu.hsp_account_id = hsp.hsp_account_id
            --left join clrmmcust.cdc_clarity_tdl_tran cdc on tdl.tdl_id = cdc.tdl_id
        -- WHERE
        -- PAT.PAT_ID in ('Z529188')
        -- AND PENC.CONTACT_DATE > TO_DATE('01/01/2025','dd/mm/yyyy')
        --  (
            --   penc.update_date BETWEEN NVL(TO_DATE('$$HistoricalStartDate','YYYYMMDD'),TO_DATE('$$Max_Rundate','YYYYMMDD')) - $$LagDays AND NVL(TO_DATE('$$HistoricalEndDate','YYYYMMDD'),TO_DATE('$$FutureDummyDate','YYYYMMDD'))
            --   OR cdc.cr_upd_date BETWEEN NVL(TO_DATE('$$HistoricalStartDate','YYYYMMDD'),TO_DATE('$$Max_Rundate','YYYYMMDD')) - $$LagDays AND NVL(TO_DATE('$$HistoricalEndDate','YYYYMMDD'),TO_DATE('$$FutureDummyDate','YYYYMMDD'))
            --  OR    lu.inst_of_update_dttm BETWEEN NVL(TO_DATE('$$HistoricalStartDate','YYYYMMDD'),TO_DATE('$$Max_Rundate','YYYYMMDD')) - $$LagDays AND NVL(TO_DATE('$$HistoricalEndDate','YYYYMMDD'),TO_DATE('$$FutureDummyDate','YYYYMMDD'))
            --   OR    a.update_date BETWEEN NVL(TO_DATE('$$HistoricalStartDate','YYYYMMDD'),TO_DATE('$$Max_Rundate','YYYYMMDD')) - $$LagDays AND NVL(TO_DATE('$$HistoricalEndDate','YYYYMMDD'),TO_DATE('$$FutureDummyDate','YYYYMMDD'))
        -- )
        ),
        FETCH_TDL_MRN AS 
            (
                SELECT 
                    CASE WHEN MergeMRN1.New_MRN IS NOT NULL THEN LTRIM(RTRIM(MergeMRN1.New_MRN)) 
                        ELSE LTRIM(RTRIM(TDL1.PAT_MRN_ID)) END AS LKP_MRN_ID
                FROM BASE_TDL TDL1
                LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_MERGE_MRN') }}   MergeMRN1 ON TDL1.PAT_MRN_ID = MergeMRN1.Old_MRN 
                --LEFT JOIN HELIX_DB_CDW_DEV.CDW_CLINICAL.DIM_MERGE_MRN  MergeMRN1 ON TDL1.PAT_MRN_ID = MergeMRN1.OldMRN 
            ),
        FETCH_TDL_MAPPLET AS 
            (
                SELECT 
                    Patients1.PATIENT_ID AS PatientID
                    ,Patients1.DATE_OF_BIRTH AS DOB
                    ,Patients1.MRN AS MRN 
                FROM FETCH_TDL_MRN FETCH_MRN1
                LEFT JOIN  {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT') }}  Patients1 ON FETCH_MRN1.LKP_MRN_ID = Patients1.MRN
            ),
        TDL AS 
        (
            SELECT 
            'PK' AS OPVISITCPT4ID
            ,OpVisits1.OP_VISIT_ID AS OPVISITID
            ,FETCH_TDL_MAPPLET1.PatientID as PATIENTID
            ,FETCH_TDL_MAPPLET1.MRN as MRN 
            ,to_char(to_number(TDL1.HSP_ACCOUNT_ID)) AS NATIVEACCTNUMSTR
            ,NULL AS CPT4POS
            ,to_char(to_number(TDL1.PAT_ENC_CSN_ID)) AS NATIVEOPVISITID
            ,to_char(to_number(TDL1.TDL_ID)) AS NATIVETRANSACTIONID
            ,LookupCPT41.CPT4_ID_SK AS CPT4ID 
            ,LTRIM(RTRIM(TDL1.CPT_CODE)) AS NATIVECPT4ID
            ,TDL1.CPT_CODE AS CPT4CODE
            ,TDL1.ORIG_SERVICE_DATE AS PROCEDUREDATE
            ,XWalkProvidersEpic1.Provider_Id AS PROVIDERID 
            ,TDL1.BILLING_PROVIDER_ID as NATIVEPROVIDERID
            ,'EPIC' AS SOURCESYSTEM
            ,'$PMWorkflowRunId' AS CREATEJOBID
            ,'$PMWorkflowRunId' AS UPDATEJOBID
            ,TDL1.UPDATE_DATE AS SOURCEDATE
            ,TDL1.RVU_OVERHEAD AS RVU
            ,TDL1.RVU_WORK AS WRVU 
            ,TDL1.ACTIVE_AR_AMOUNT AS CHARGEAMT
            ,TDL1.PROCEDURE_QUANTITY AS UNITS 
            ,TDL1.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
            --,SESSSTARTTIME AS UPDATEJOBDATE
            ,NULL AS UPDATEJOBDATE
            -- ,'MD5' AS UPDATEKEY
            ,CASE WHEN TDL1.DELETEROW IS NOT NULL THEN 'Y' ELSE 'N' END AS ETL_DELETE_FLG    
            ,CASE WHEN TDL1.DELETEROW IS NOT NULL AND OpVisitsCpt41.ETL_DELETE_DTTM IS NULL THEN CURRENT_TIMESTAMP
                WHEN TDL1.DELETEROW IS NULL AND OpVisitsCpt41.ETL_DELETE_DTTM IS NOT NULL THEN OpVisitsCpt41.ETL_DELETE_DTTM
                ELSE NULL END AS ETL_DELETE_DTTM
            ,BillSystem.BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
            ,'8' AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
            FROM BASE_TDL TDL1 
            LEFT JOIN {{ source('helix_analytics_de_proj_cdw','FACT_OUTPATIENT_ENCOUNTER') }}   OpVisits1 
            ON to_char(to_number(TDL1.PAT_ENC_CSN_ID)) = OpVisits1.Native_Op_Visit_ID
            LEFT JOIN FETCH_TDL_MAPPLET FETCH_TDL_MAPPLET1 ON TDL1.PAT_MRN_ID = FETCH_TDL_MAPPLET1.MRN
            LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CHARGE_BILLING_SYSTEM') }}   BillSystem ON BillSystem.NATIVE_BILLING_SYSTEM_ID = '8'
            LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CPT4') }}  LookupCPT41 ON LTRIM(RTRIM(TDL1.CPT_CODE)) = LookupCPT41.Cpt4_Code   
            LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }}  XWalkProvidersEpic1 
            ON TDL1.BILLING_PROVIDER_ID = XWalkProvidersEpic1.Native_Provider_Id 
            LEFT JOIN (SELECT * FROM {{ this }} 
            WHERE DATA_SOURCE_NAME='EPIC' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='8'
            )  OpVisitsCpt41 ON to_char(to_number(TDL1.PAT_ENC_CSN_ID)) = OpVisitsCpt41.Native_Transaction_ID 
            
        ),
        TDL_COLS AS 
        (
            SELECT 
            TDL.OpVisitCpt4ID AS OpVisitCpt4ID
        --  ,TDL.LKP_OpVisitCpt4ID AS LKP_OpVisitCpt4ID
            ,TDL.OPVISITID AS OPVISITID
            ,TDL.PATIENTID AS PATIENTID
            ,TDL.MRN AS MRN
            ,TDL.NATIVEACCTNUMSTR AS NATIVEACCTNUMSTR
            ,TDL.CPT4POS AS CPT4POS
            ,TDL.NATIVEOPVISITID AS NATIVEOPVISITID
            ,TDL.NATIVETRANSACTIONID AS NATIVETRANSACTIONID
            ,TDL.CPT4ID AS CPT4ID
            ,TDL.NATIVECPT4ID AS NATIVECPT4ID
            ,TDL.CPT4CODE AS CPT4CODE
            ,TDL.PROCEDUREDATE AS PROCEDUREDATE
            ,TDL.PROVIDERID AS PROVIDERID
            ,TDL.NATIVEPROVIDERID AS NATIVEPROVIDERID
            ,TDL.SOURCESYSTEM AS SOURCESYSTEM
            ,TDL.CREATEJOBID AS CREATEJOBID
            ,TDL.UPDATEJOBID AS UPDATEJOBID
            ,TDL.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
            ,TDL.SOURCEDATE AS SOURCEDATE
            ,TDL.RVU AS RVU
            ,TDL.WRVU AS WRVU
            ,TDL.CHARGEAMT AS CHARGEAMT
            ,TDL.UNITS AS UNITS
            ,TDL.UPDATEJOBDATE AS UPDATEJOBDATE
        -- ,MD5(RTRIM(TDL.OpVisitCpt4ID || '~' || TDL.LKP_OpVisitCpt4ID || '~' || TDL.OPVISIT || '~' || TDL.PATIENTID || '~' || TDL.NATIVEACCTNUMSTR || '~' || TDL.CPT4POS || '~' || 
        -- TDL.NATIVEOPVISITID || '~' || TDL.NATIVETRANSACTIONID || '~' || TDL.CPT4ID || '~' || TDL.NATIVECPT4ID || '~' || TDL.CPT4CODE || '~' || TDL.PROCEDUREDATE || '~' || TDL.PROVIDERID || '~' || 
        --  TDL.NATIVEPROVIDERID || '~' || TDL.SOURCESYSTEM || '~' || TDL.CREATEJOBID || '~' || TDL.UPDATEJOBID || '~' || TDL.SOURCEDATE || '~' || TDL.RVU || '~' || TDL.WRVU || '~' || 
        --  TDL.UNITS || '~' || TDL.UPDATEJOBDATE || '~' || TDL.CHARGE_LINE_BILLING_SYSTEM_ID || '~' || TDL.NATIVE_CHG_LINE_BILL_SYSTEM_ID || '~' ||  TDL.ETL_DELETE_FLG || '~' || 
        --  TDL.ETL_DELETE_DTTM || '~' || 
        --  i_UpdateKey200,'~')) AS UPDATEKEY
            ,MD5(RTRIM(TDL.OpVisitCpt4ID || '~' ||TDL.OPVISITID || '~' ||TDL.PATIENTID || '~' ||TDL.NATIVEACCTNUMSTR || '~' ||TDL.CPT4POS || '~' ||TDL.NATIVEOPVISITID || '~' ||TDL.NATIVETRANSACTIONID || '~' ||TDL.CPT4ID || '~' ||TDL.NATIVECPT4ID || '~' ||TDL.CPT4CODE || '~' ||TDL.PROCEDUREDATE || '~' ||TDL.PROVIDERID || '~' ||TDL.NATIVEPROVIDERID || '~' ||TDL.SOURCESYSTEM || '~' ||TDL.CREATEJOBID || '~' ||TDL.UPDATEJOBID || '~' ||TDL.SOURCEDATE || '~' ||TDL.RVU || '~' ||TDL.WRVU || '~' ||TDL.UNITS || '~' ||TDL.UPDATEJOBDATE || '~' ||TDL.CHARGE_LINE_BILLING_SYSTEM_ID || '~' ||TDL.NATIVE_CHG_LINE_BILL_SYSTEM_ID || '~' ||TDL.ETL_DELETE_FLG || '~' ||TDL.ETL_DELETE_DTTM )) AS UPDATE_KEY
            ,TDL.ETL_DELETE_FLG AS ETL_DELETE_FLG
            ,TDL.ETL_DELETE_DTTM AS ETL_DELETE_DTTM
            ,TDL.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
            ,TDL.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
            FROM TDL
        )
        ,FINAL_TDL AS 
        (
            SELECT DISTINCT 
            'OUTPATIENT' AS ENCOUNTER_TYPE
            ,HELIX_DB_STG_DEV.STG_CLINICAL.SEQ_CPT4ID.NEXTVAL AS OP_VISIT_CPT4_ID
            ,TDL_COLS_1.OPVISITID AS OP_VISIT_ID
            ,TDL_COLS_1.NATIVEOPVISITID AS NATIVE_OP_VISIT_ID
            ,TDL_COLS_1.Cpt4Pos AS CPT4_POS
            ,TDL_COLS_1.Cpt4ID AS CPT4_ID
            ,TDL_COLS_1.NativeCpt4ID AS NATIVE_CPT4_ID
            ,TDL_COLS_1.Cpt4Code AS CPT4_CODE
            ,TDL_COLS_1.ProcedureDate AS PROCEDURE_DATE
            ,TDL_COLS_1.ProviderID AS PROVIDER_ID
            ,TDL_COLS_1.NativeProviderID AS NATIVE_PROVIDER_ID
            ,TDL_COLS_1.SourceDate AS SOURCE_DATE
            ,TDL_COLS_1.NATIVEACCTNUMSTR AS NATIVE_ACCT_NUM_ID
            ,TDL_COLS_1.UPDATE_KEY AS UPDATE_KEY
            ,TDL_COLS_1.ETL_DELETE_FLG AS ETL_DELETE_FLG
            ,TDL_COLS_1.ETL_DELETE_DTTM AS ETL_DELETE_DTTM
            ,TDL_COLS_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
            ,TDL_COLS_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
            ,TDL_COLS_1.NativeTransactionID AS NATIVE_TRANSACTION_ID
            ,'EPIC' AS DATA_SOURCE_NAME
            ,TDL_COLS_1.RVU AS RELATIVE_VALUE_UNIT
            ,TDL_COLS_1.WRVU AS WORK_RELATIVE_VALUE_UNIT
            ,TDL_COLS_1.CHARGEAMT AS CHARGE_AMOUNT
            ,TDL_COLS_1.UNITS AS UNITS
            ,TDL_COLS_1.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
            FROM TDL_COLS TDL_COLS_1
        )
        SELECT *, {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }} FROM FINAL_TDL

{% if is_incremental() %}
    WHERE FINAL_TDL.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLINICAL_OPVISITS_CPT4_TDL.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	 
