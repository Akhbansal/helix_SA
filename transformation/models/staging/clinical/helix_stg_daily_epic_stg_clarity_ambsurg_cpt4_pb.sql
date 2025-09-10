--Model to load incremental data to STG_CLINICAL_AMBSURG_CPT4_PB
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_AMBSURG_CPT4_PB',
    unique_key=['NATIVE_AMBSURG_ID','CPT4_POS','CPT4_ID','CPT4_CODE'],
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

with ambsurgcpt4_pb as (
SELECT Distinct PBTX.PAT_ENC_CSN_ID
, PBTX.TX_ID
, tdl.TX_NUM
, PBTX.CPT_CODE AS CPT_CODE
, PBTX.SERVICE_DATE AS SERVICE_DATE
, PBTX.BILLING_PROV_ID AS BILLING_PROV_ID
, PENC.HSP_ACCOUNT_ID
, PBTX.UPDATE_DATE AS UPDATE_DATE
,CASE WHEN PBTX.VOID_DATE IS NOT NULL THEN 'Delete'
ELSE NULL END AS DEPLOYMENT_ID
,PBTX.PATIENT_ID as DELETERECORD
, PENC.LAST_MODIFIED_DATE
FROM {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} PENC 
left JOIN {{ source('helix_analytics_de_proj_raw','RAW_IP_DATA_STORE') }} ids ON ids.EPT_CSN = PENC.PAT_ENC_CSN_ID
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_OR_LOG') }} ol ON ol.INPATIENT_DATA_ID = ids.INPATIENT_DATA_ID AND ol.PAT_TYPE_C = 106
JOIN {{ source('helix_analytics_de_proj_raw','RAW_ARPB_TRANSACTIONS') }} PBTX ON PBTX.PAT_ENC_CSN_ID=penc.PAT_ENC_CSN_ID and PBTX.CPT_CODE IS NOT NULL
JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_TDL_TRAN') }} tdl ON tdl.TX_ID=PBTX.TX_ID AND tdl.CPT_CODE IS NOT NULL AND tdl.DETAIL_TYPE=1
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP') }} EAP ON PBTX.PROC_ID = EAP.PROC_ID AND EAP.TYPE_C =1
--LEFT JOIN $$clrmmcust_schema.CDC_PAT_ENC_HSP cr ON cr.PAT_ENC_CSN_ID = to_char(penc.PAT_ENC_CSN_ID)   -- EPIC Upgrade 7-20-2020, CR_STAT_ALTER Replacement
JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt_adm ON adt_adm.EVENT_ID = PENC.OP_ADM_EVENT_ID AND adt_adm.DELETE_TIME IS NULL AND adt_adm.PAT_CLASS_C = 106
WHERE  (ol.PAT_TYPE_C = 106 OR PENC.HOSP_SERV_C IS NOT NULL )
 and  (
  PENC.HOSP_DISCH_TIME IS NULL
  OR PENC.HOSP_DISCH_TIME >= to_date('01/30/2016 00:00:00', 'mm/dd/yyyy hh24:mi:ss')
   )
   AND (PENC.HSP_ACCOUNT_ID is not null and PENC.PAT_ID is not null)

) 
,
final_query as (
 select bq.*,
		to_char(to_number(HSP_ACCOUNT_ID)) as NativeAcctNumID,
		to_char(to_number(PAT_ENC_CSN_ID)) as NativeEncoutnerID,
		to_char(to_number(TX_ID)) as NATIVE_TRANSACTION_ID,
		bq.TX_NUM as CPT4_POS,

		--IIF(isnull(DELETERECORD)=FALSE, 'Y','N')
		case when bq.DELETERECORD is not null then 'Y'
		else 'N' end as ETL_DELETE_FLG,
		'8' as NATIVE_CHG_LINE_BILL_SYSTEM_ID
		
		 from ambsurgcpt4_pb bq
),
select_query as (  	  
	  select DISTINCT 
			
			AmbSurg.AMBSURG_ID as AMBSURG_ID,
			bq.NativeEncoutnerID  as NATIVE_AMBSURG_ID ,
			bq.CPT4_POS ,
			lkp_cpt4.CPT4_ID_SK as CPT4_ID ,
			bq.CPT_CODE as NATIVE_CPT4_ID,
			bq.CPT_CODE as NATIVE_Cpt4_Code,
			bq.CPT_CODE as Cpt4_Code,
			bq.SERVICE_DATE as Procedure_Date,
			lkp_provider_epic.Provider_Id as Provider_Id,
			bq.BILLING_PROV_ID as Native_Provider_Id,
			bq.UPDATE_DATE as SOURCE_DATE,
			bq.NativeAcctNumID as Native_Acct_Num_ID,
			--update_key
			bq.deleterecord,
			bq.ETL_DELETE_FLG,
	--IIF(isnull(DELETERECORD)=FALSE  and isnull(lkp_EDW_DELETE_DTTM)=TRUE,SYSDATE,IIF(isnull(DELETERECORD)=TRUE,null,IIF(isnull(DELETERECORD)=FALSE and isnull(lkp_EDW_DELETE_DTTM)=FALSE,lkp_EDW_DELETE_DTTM)))
		case when DELETERECORD is not null and AmbSurgCpt4.ETL_DELETE_DTTM is null then CURRENT_DATE()
		when DELETERECORD is null then null 
		when DELETERECORD is not null and AmbSurgCpt4.ETL_DELETE_DTTM is not null then AmbSurgCpt4.ETL_DELETE_DTTM end as ETL_DELETE_DTTM,
		lkp_ChargeLine.BILLING_SYSTEM_ID as CHARGE_LINE_BILLING_SYSTEM_ID,
		bq.NATIVE_CHG_LINE_BILL_SYSTEM_ID,
		bq.NATIVE_TRANSACTION_ID ,
		bq.LAST_MODIFIED_DATE

			
	from final_query bq
	  left join {{ source('helix_analytics_de_proj_cdw','FACT_AMBSURG_ENCOUNTER') }} AmbSurg
	  on AmbSurg.Native_AmbSurg_ID = bq.NativeEncoutnerID
	  
	  left join {{ source('helix_analytics_de_proj_cdw','DIM_CPT4') }} lkp_cpt4
	  on lkp_cpt4.CPT4_CODE = bq.CPT_CODE
	  
	  left join {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }} lkp_provider_epic
	  on lkp_provider_epic.NATIVE_PROVIDER_ID = bq.BILLING_PROV_ID
	  
	  left join (select * from {{ this }} where DATA_SOURCE_NAME='EPIC' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='8') AmbSurgCpt4
	  on AmbSurgCpt4.Native_AmbSurg_ID = bq.NativeEncoutnerID 
	  AND AmbSurgCpt4.Cpt4_Pos = bq.Cpt4_Pos AND AmbSurgCpt4.NATIVE_TRANSACTION_ID = bq.NATIVE_TRANSACTION_ID
	  
	  left join {{ source('helix_analytics_de_proj_cdw','DIM_CHARGE_BILLING_SYSTEM') }} lkp_ChargeLine
	  on lkp_ChargeLine.NATIVE_BILLING_SYSTEM_ID = to_char(to_number(bq.TX_ID))
)

select 'AMBSURG' as ENCOUNTER_TYPE ,
     HELIX_DB_STG_DEV.STG_CLINICAL.SEQ_CPT4ID.NEXTVAL AS AMBSURG_CPT4_ID,
	 AMBSURG_ID,
	 NATIVE_AMBSURG_ID,
	 CPT4_POS,
	 CPT4_ID,
	 NATIVE_CPT4_ID,
	 CPT4_CODE,
	 PROCEDURE_DATE,
	 PROVIDER_ID,
	 NATIVE_PROVIDER_ID,
	 SOURCE_DATE,
	 NATIVE_ACCT_NUM_ID,
	 MD5(RTRIM(AMBSURG_ID || '~' || NATIVE_AMBSURG_ID || '~' || CPT4_POS || '~' || CPT4_ID || '~' || NATIVE_CPT4_CODE || '~' || CPT4_CODE || '~' || PROCEDURE_DATE || '~' || PROVIDER_ID || '~' || NATIVE_PROVIDER_ID || '~' || NATIVE_ACCT_NUM_ID || '~' || CHARGE_LINE_BILLING_SYSTEM_ID || '~' || NATIVE_TRANSACTION_ID || '~' || ETL_DELETE_FLG || '~' || ETL_DELETE_DTTM,'~'))  AS UPDATE_KEY ,
	 ETL_DELETE_FLG,
	 ETL_DELETE_DTTM,
	 CHARGE_LINE_BILLING_SYSTEM_ID,
	 NATIVE_CHG_LINE_BILL_SYSTEM_ID,
	 NATIVE_TRANSACTION_ID,
	 'EPIC' AS DATA_SOURCE_NAME,
    LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
	
	 from select_query  
	 
{% if is_incremental() %}
    WHERE select_query.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLINICAL_AMBSURG_CPT4_PB.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	 
