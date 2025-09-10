 --Model to load incremental data from STG_CLINICAL_ERVISITS_ICD10SX
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_ERVISITS_ICD10SX',
    unique_key=['ICD10_SX_POS','NATIVE_ER_VISIT_ID','ICD10_SX_ID','ICD10_SX_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_HSP_ACCT_PX_LIST'),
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
WITH ERVISITS_10SX_SQ1 AS 
(
    SELECT DISTINCT TO_CHAR(TO_NUMBER(pxl.HSP_ACCOUNT_ID)) AS NativeAcctNumID, 
    pxl.LINE AS Icd10sxPos,
    pxl.FINAL_ICD_PX_ID AS NativeIcd10sxID, 
    px.REF_BILL_CODE as Icd10sxCode, 
    pxl.PROC_DATE AS ProcedureDate, 
    pxl.PROC_PERF_PROV_ID AS NativeProviderID, 
    nvl(nvl(hsp.INIT_CODING_DATE,CODING_DATETIME),hsp.RECORD_CREATE_DATE) AS SourceDate, 
    TO_CHAR(TO_NUMBER(pe.PAT_ENC_CSN_ID)) AS NativeEncoutnerID,
	pxl.LAST_MODIFIED_DATE
    FROM {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_PX_LIST') }} pxl
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.HSP_ACCOUNT_ID=pxl.HSP_ACCOUNT_ID
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} pe ON pe.HSP_ACCOUNT_ID=hsp.HSP_ACCOUNT_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CL_ICD_PX') }} px ON px.ICD_PX_ID=pxl.FINAL_ICD_PX_ID
    LEFT JOIN
    (
    select  pat_ev.pat_enc_csn_id, 
    ev.EVENT_DEPT_ID,
    ev.event_id,
    ev.line,
    ev.event_time,
    rank() over (partition by  pat_ev.pat_enc_csn_id order by pat_ev.pat_enc_csn_id, line ) as Rank
    FROM {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_PAT_INFO') }} pat_ev
    inner join {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_EVENT_INFO') }} ev on pat_ev.event_id = ev.event_id
    where event_type = 50 -- 'Patient arrived in ED'
    and event_status_c is null -- active records
    ) arv on pe.pat_enc_csn_id = arv.pat_enc_csn_id and arv.Rank = 1
    WHERE hsp.ACCT_BASECLS_HA_C IN (3) 
    AND (
    pe.EMER_ADM_DATE  IS NOT NULL 
    OR 
    (
    pe.ADT_ARRIVAL_TIME is not null
    and 
    arv.EVENT_TIME is not null
    )
    ) 
    --AND px.REF_BILL_CODE = '4A0HXCZ'
    --AND pxl.PROC_PERF_PROV_ID = '87641'
   
)

,EXPRSN1 AS(
    SELECT 
    ErVisits1.NATIVE_ER_VISIT_ID AS Archive_NativeErVisitID
    ,ErVisitsIcd10sx1.ER_VISIT_ICD10_SX_ID AS lkp_ErVisitsIcd10sxID
    ,ErVisits2.ER_VISIT_ID_SK AS lkp_ErVisitID
    ,ErVisitsIcd10sx1.Update_Key AS lkp_UpdateKey
    ,ERVISITS_10SX_SQ1_1.NativeEncoutnerID as NativeEncoutnerID
    ,ErVisitsIcd10sx1.ETL_DELETE_DTTM AS trgt_EDW_DELETE_FLG
    ,ErVisitsIcd10sx1.ETL_DELETE_DTTM AS trgt_EDW_DELETE_DTTM
    ,ERVISITS_10SX_SQ1_1.Icd10sxPos AS Icd10sxPos
    ,ERVISITS_10SX_SQ1_1.NativeIcd10sxID AS NativeIcd10sxID
    ,ERVISITS_10SX_SQ1_1.Icd10sxCode AS Icd10sxCode
    ,LookupICD10SX1.ICD10_SX_ID AS Icd10sxID
    ,ERVISITS_10SX_SQ1_1.ProcedureDate AS ProcedureDate
    ,XWalkProvidersEpic1.XWALK_PROVIDERS_EPIC_ID AS ProviderId
    ,ERVISITS_10SX_SQ1_1.NativeProviderID AS NativeProviderID
    ,ERVISITS_10SX_SQ1_1.SourceDate AS SourceDate
    ,ERVISITS_10SX_SQ1_1.NativeAcctNumID AS NativeAcctNumID
	,ERVISITS_10SX_SQ1_1.LAST_MODIFIED_DATE

    FROM ERVISITS_10SX_SQ1 ERVISITS_10SX_SQ1_1 

    LEFT JOIN (SELECT * FROM  {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} WHERE NATIVE_ER_VISIT_ID <> NATIVE_ACCOUNT_NUMBER_ID) ErVisits1 
			ON ERVISITS_10SX_SQ1_1.NativeEncoutnerID = ErVisits1.NATIVE_ER_VISIT_ID 
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_stg','STG_CLINICAL_ERVISITS_ICD10SX') }} WHERE data_source_name='EPIC')ErVisitsIcd10sx1 
				ON ERVISITS_10SX_SQ1_1.NativeEncoutnerID = ErVisitsIcd10sx1.NATIVE_ER_VISIT_ID AND ERVISITS_10SX_SQ1_1.Icd10sxPos = ErVisitsIcd10sx1.Icd10_sx_Pos
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} WHERE data_source_name='CLARITY')ErVisits2 
		ON ERVISITS_10SX_SQ1_1.NativeEncoutnerID = ErVisits2.NATIVE_ER_VISIT_ID 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ICD10SX') }} LookupICD10SX1 ON ERVISITS_10SX_SQ1_1.Icd10sxCode = LookupICD10SX1.ICD10_SX_CODE 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }} XWalkProvidersEpic1 ON ERVISITS_10SX_SQ1_1.NativeProviderId = XWalkProvidersEpic1.NATIVE_PROVIDER_ID 
)

,ERVISITS_10SX_SQ2 AS
(
    SELECT 
    Er_Visit_Icd10_sx_ID as Er_Visit_Icd10sx_ID
    ,Er_Visit_ID
    ,Icd10_sx_Pos as Icd10sx_Pos
    ,NATIVE_ER_VISIT_ID
    ,ETL_DELETE_FLG
    ,ETL_DELETE_DTTM
    FROM HELIX_DB_STG_DEV.STG_CLINICAL.STG_CLINICAL_ERVISITS_ICD10SX
    WHERE data_source_name='EPIC' and ETL_DELETE_FLG='N'
)

,EXPRSN2 AS 
(
    SELECT 
    ErVisits1.ER_VISIT_ID_SK AS NativeErVisitID_Arch_Check
    ,ErVisits2.ER_VISIT_ID_SK AS ErVisitID_Arch_Check
    ,ERVISITS_10SX_SQ2_1.Er_Visit_Icd10sx_ID AS ErVisitsIcd10sxID
    ,ERVISITS_10SX_SQ2_1.Er_Visit_ID AS ErVisitID
    ,ERVISITS_10SX_SQ2_1.Icd10sx_Pos AS Icd10sxPos
    ,ERVISITS_10SX_SQ2_1.NATIVE_ER_VISIT_ID AS NATIVEERVISITID
    ,ERVISITS_10SX_SQ2_1.ETL_DELETE_FLG AS EDW_DELETE_FLG
    ,ERVISITS_10SX_SQ2_1.ETL_DELETE_DTTM AS EDW_DELETE_DTTM
    FROM ERVISITS_10SX_SQ2 ERVISITS_10SX_SQ2_1
    LEFT JOIN (SELECT * FROM  {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} WHERE NATIVE_ER_VISIT_ID <> NATIVE_ACCOUNT_NUMBER_ID) ErVisits1 
    ON ERVISITS_10SX_SQ2_1.NATIVE_ER_VISIT_ID = ErVisits1.NATIVE_ER_VISIT_ID  
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} WHERE Source_System='CLARITY')ErVisits2 ON ERVISITS_10SX_SQ2_1.NATIVE_ER_VISIT_ID = ErVisits2.NATIVE_ER_VISIT_ID 
)

,ERVISITS_10SX_SQ3 AS 
(
    SELECT DISTINCT TO_CHAR(TO_NUMBER(pe.PAT_ENC_CSN_ID)) AS NativeErVisitID
    FROM {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_PX_LIST') }} pxl
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.HSP_ACCOUNT_ID=pxl.HSP_ACCOUNT_ID
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} pe ON pe.HSP_ACCOUNT_ID=hsp.HSP_ACCOUNT_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CL_ICD_PX') }} px ON px.ICD_PX_ID=pxl.FINAL_ICD_PX_ID
    -- LEFT JOIN $$clrmmcust_schema.CDC_HSP_ACCOUNT crs ON crs.HSP_ACCOUNT_ID=hsp.HSP_ACCOUNT_ID        -- EPIC Upgrade 7-17-2020, CR_STAT_ALTER Replacement
    -- LEFT JOIN $$clrmmcust_schema.CDC_PAT_ENC_HSP crs2 ON crs2.PAT_ENC_CSN_ID=pe.PAT_ENC_CSN_ID       -- EPIC Upgrade 7-17-2020, CR_STAT_ALTER Replacement
   -- LEFT JOIN HSP_ACCT_LAST_UPDATE@clrprod lu ON lu.HSP_ACCOUNT_ID=pxl.HSP_ACCOUNT_ID
    LEFT JOIN
    (
    select  pat_ev.pat_enc_csn_id, 
    ev.EVENT_DEPT_ID,
    ev.event_id,
    ev.line,
    ev.event_time,
    rank() over (partition by  pat_ev.pat_enc_csn_id order by pat_ev.pat_enc_csn_id, line ) as Rank
    FROM {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_PAT_INFO') }} pat_ev
    inner join {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_EVENT_INFO') }} ev on pat_ev.event_id = ev.event_id
    where event_type = 50 -- 'Patient arrived in ED'
    and event_status_c is null -- active records
    ) arv on pe.pat_enc_csn_id = arv.pat_enc_csn_id and arv.Rank = 1
    WHERE hsp.ACCT_BASECLS_HA_C IN (3) 
    AND (
    pe.EMER_ADM_DATE  IS NOT NULL 
    OR 
    (
    pe.ADT_ARRIVAL_TIME is not null
    and 
    arv.EVENT_TIME is not null
    )
    ) 
    UNION
    SELECT DISTINCT   TO_CHAR(TO_NUMBER(pe.PAT_ENC_CSN_ID)) AS NativeErVisitID
    FROM 
 
    {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_PX_LIST') }} h
     JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} pe ON pe.HSP_ACCOUNT_ID=h.HSP_ACCOUNT_ID
    WHERE h.HSP_ACCOUNT_ID IS NULL
)

, JOINER1 AS
(
    SELECT 
    ERVISITS_10SX_SQ3_1.NativeErVisitID AS NativeErVisitID
    ,EXPRSN2_1.ErVisitsIcd10sxID AS ErVisitsIcd10sxID
    ,EXPRSN2_1.ErVisitID AS ErVisitID
    ,EXPRSN2_1.Icd10sxPos AS Icd10sxPos
   
    ,EXPRSN2_1.NativeErVisitID AS NativeErVisitID1
    ,EXPRSN2_1.EDW_DELETE_FLG AS EDW_DELETE_FLG
    ,EXPRSN2_1.EDW_DELETE_DTTM AS EDW_DELETE_DTTM
    ,EXPRSN2_1.NativeErVisitID_Arch_Check AS NativeErVisitID_Arch_Check
    ,EXPRSN2_1.ErVisitID_Arch_Check AS ErVisitID_Arch_Check
    FROM EXPRSN2 EXPRSN2_1
    LEFT JOIN ERVISITS_10SX_SQ3 ERVISITS_10SX_SQ3_1 ON EXPRSN2_1.NativeErVisitID = ERVISITS_10SX_SQ3_1.NativeErVisitID 
    WHERE ERVISITS_10SX_SQ3_1.NativeErVisitID IS NOT NULL 
)

, JOINER2 AS
(
    SELECT 
    EXPRSN1_1.Archive_NativeErVisitID AS Archive_NativeErVisitID
    ,EXPRSN1_1.lkp_ErVisitsIcd10sxID AS lkp_ErVisitsIcd10sxID
    ,EXPRSN1_1.lkp_ErVisitID AS lkp_ErVisitID
    ,EXPRSN1_1.lkp_UpdateKey AS lkp_UpdateKey
    ,EXPRSN1_1.NativeEncoutnerID AS NativeEncoutnerID
    ,EXPRSN1_1.trgt_EDW_DELETE_FLG AS trgt_EDW_DELETE_FLG
    ,EXPRSN1_1.trgt_EDW_DELETE_DTTM AS trgt_EDW_DELETE_DTTM
    ,EXPRSN1_1.Icd10sxPos AS Icd10sxPos
    ,EXPRSN1_1.NativeIcd10sxID AS NativeIcd10sxID
    ,EXPRSN1_1.Icd10sxCode AS Icd10sxCode
    ,EXPRSN1_1.Icd10sxID AS Icd10sxID
    ,EXPRSN1_1.ProcedureDate AS ProcedureDate
    ,EXPRSN1_1.ProviderId AS ProviderId
    ,EXPRSN1_1.NativeProviderID AS NativeProviderID
    ,EXPRSN1_1.SourceDate AS SourceDate
    ,EXPRSN1_1.NativeAcctNumID AS NativeAcctNumID
    ,JOINER1_1.ErVisitsIcd10sxID AS ErVisitsIcd10sxID_del
    ,JOINER1_1.Icd10sxPos AS Icd10sxPos_del
    ,JOINER1_1.NativeErVisitID1 AS NativeErVisitID_del
    ,JOINER1_1.EDW_DELETE_FLG AS lkp_EDW_DELETE_FLG
    ,JOINER1_1.EDW_DELETE_DTTM AS lkp_EDW_DELETE_DTTM
    ,MD5(RTRIM(EXPRSN1_1.Archive_NativeErVisitID || '~' ||EXPRSN1_1.lkp_ErVisitsIcd10sxID || '~' || EXPRSN1_1.lkp_ErVisitID || '~' || EXPRSN1_1.NativeEncoutnerID || '~' || EXPRSN1_1.trgt_EDW_DELETE_DTTM || '~' || EXPRSN1_1.Icd10sxPos || '~' || EXPRSN1_1.NativeIcd10sxID || '~' || EXPRSN1_1.Icd10sxCode || '~' || EXPRSN1_1.Icd10sxID || '~' || EXPRSN1_1.ProcedureDate || '~' || EXPRSN1_1.NativeProviderID || '~' || EXPRSN1_1.NativeAcctNumID || '~' || JOINER1_1.ErVisitsIcd10sxID || '~' || JOINER1_1.Icd10sxPos || '~' ||JOINER1_1.NativeErVisitID1,'~')) AS UPDATEKEY
	,EXPRSN1_1.LAST_MODIFIED_DATE

    FROM EXPRSN1 EXPRSN1_1
    FULL OUTER JOIN JOINER1 JOINER1_1 ON EXPRSN1_1.lkp_ErVisitsIcd10sxID = JOINER1_1.ErVisitsIcd10sxID
    AND EXPRSN1_1.Icd10sxPos = JOINER1_1.Icd10sxPos
)

,FINAL_ERVISIT_SX AS 
(
    SELECT DISTINCT 
    JOINER2_1.lkp_ErVisitID AS ErVisitID
    ,JOINER2_1.Icd10sxPos AS Icd10sxPos
    ,JOINER2_1.NativeEncoutnerID AS NativeErVisitID
    ,JOINER2_1.Icd10sxID AS Icd10sxID
    ,JOINER2_1.NativeIcd10sxID AS NativeIcd10sxID
    ,JOINER2_1.Icd10sxCode AS Icd10sxCode
    ,JOINER2_1.ProcedureDate AS ProcedureDate
    ,JOINER2_1.ProviderID AS ProviderID
    ,JOINER2_1.NativeProviderID AS NativeProviderID
    ,NULL AS AnesthesiaID
    ,NULL AS NativeAnesthesiaID
    ,NULL AS TissueID
    ,NULL AS NativeTissueID
    ,SourceDate AS SourceDate
    ,'EPIC' AS SourceSystem
    ,JOINER2_1.NativeAcctNumID AS NativeAcctNumID
    ,JOINER2_1.UPDATEKEY AS UPDATEKEY
    ,NULL AS ETL_DELETE_FLG
    ,NULL AS ETL_DELETE_DTTM
	,LAST_MODIFIED_DATE
    FROM JOINER2 JOINER2_1
	WHERE Icd10sxPos IS NOT NULL 

)
SELECT 'ER_VISITS' as ENCOUNTER_TYPE ,
	HELIX_DB_STG_DEV.STG_CLINICAL.SEQ_ICD10SXID.NEXTVAL AS ER_VISIT_ICD10_SX_ID ,
	ErVisitID as ER_VISIT_ID ,
	Icd10sxPos as ICD10_SX_POS ,
	NativeErVisitID as NATIVE_ER_VISIT_ID ,
	Icd10sxID as ICD10_SX_ID ,
	NativeIcd10sxID as NATIVE_ICD10SX_ID ,
	Icd10sxCode as ICD10_SX_CODE ,
	ProcedureDate as PROCEDURE_DATE ,
	ProviderID as PROVIDER_ID ,
	NativeProviderID as NATIVE_PROVIDER_ID ,
	AnesthesiaID as ANESTHESIA_ID ,
	NativeAnesthesiaID as NATIVE_ANESTHESIA_ID ,
	TissueID as TISSUE_ID ,
	NativeTissueID as NATIVE_TISSUE_ID ,
	SourceDate as SOURCE_DATE ,
	UPDATEKEY as UPDATE_KEY ,
	NativeAcctNumID as NATIVE_ACCT_NUM_ID ,
	ETL_DELETE_FLG ,
	ETL_DELETE_DTTM ,
	'EPIC' AS DATA_SOURCE_NAME ,
	LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}   
FROM FINAL_ERVISIT_SX


{% if is_incremental() %}
    WHERE FINAL_ERVISIT_SX.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLINICAL_ERVISITS_ICD10SX.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}