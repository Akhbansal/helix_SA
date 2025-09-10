--Model to load incremental data to STG_CLINICAL_AMBSURG_ICD10SX
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_AMBSURG_ICD10SX',
    unique_key=['ICD10SX_POS','NATIVE_AMBSURG_ID','ICD10SX_ID','ICD10SX_CODE'],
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

with amsurgicd10sx_for_joiner_1 as ( -- table has to be created

	select AMBSURG_ICD10SX_ID,ICD10SX_POS,NATIVE_AMBSURG_ID from {{ this }}
	where DATA_SOURCE_NAME='EPIC' and ETL_DELETE_FLG='N'  -- these filters mentioned in mapping for source table
) ,
pat_enc_hsp_1 as (
	SELECT DISTINCT  enc1.PAT_ENC_CSN_ID,
				to_char(to_number(enc1.PAT_ENC_CSN_ID)) as NativeAmbSurgID
FROM {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_PX_LIST') }}  pxl
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc1 ON enc1.HSP_ACCOUNT_ID = pxl.HSP_ACCOUNT_ID
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.HSP_ACCOUNT_ID = pxl.HSP_ACCOUNT_ID
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CL_ICD_PX') }} px ON px.ICD_PX_ID = pxl.FINAL_ICD_PX_ID
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_IP_DATA_STORE') }} ids ON ids.EPT_CSN = enc1.PAT_ENC_CSN_ID
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_OR_LOG') }} ol ON ol.INPATIENT_DATA_ID = ids.INPATIENT_DATA_ID
JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt_adm ON adt_adm.EVENT_ID = enc1.OP_ADM_EVENT_ID AND adt_adm.DELETE_TIME IS NULL AND adt_adm.PAT_CLASS_C = 106
WHERE  (ol.PAT_TYPE_C = 106 OR enc1.HOSP_SERV_C IS NOT NULL )
and  (
		  enc1.HOSP_DISCH_TIME IS NULL
		  OR enc1.HOSP_DISCH_TIME >= to_date('01/30/2016 00:00:00', 'mm/dd/yyyy hh24:mi:ss')
		  )
		  --and enc1.pat_id='Z392548'
		  and  (enc1.HSP_ACCOUNT_ID is not null and enc1.PAT_ID is not null) -- mandatory check 

UNION

SELECT DISTINCT  pe.PAT_ENC_CSN_ID,
				to_char(to_number(pe.PAT_ENC_CSN_ID)) as NativeAmbSurgID
FROM   {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_PX_LIST') }} h 
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} pe ON pe.HSP_ACCOUNT_ID=h.HSP_ACCOUNT_ID
--WHERE h.HSP_ACCOUNT_ID IS NULL
where  (pe.HSP_ACCOUNT_ID is not null and pe.PAT_ID is not null)
) ,
joiner1 as (

	select src_1.AMBSURG_ICD10SX_ID as AmbSurgIcd10sxID_del,
			src_1.ICD10SX_POS 
		from amsurgicd10sx_for_joiner_1 src_1
	join pat_enc_hsp_1 src_2 
	on src_2.NativeAmbSurgID = src_1.NATIVE_AMBSURG_ID

),

hsp_acct_cpt_codes as (
	SELECT DISTINCT pxl.HSP_ACCOUNT_ID
 , pxl.LINE
 , pxl.FINAL_ICD_PX_ID as NativeIcd10sxID
 , px.REF_BILL_CODE as PX_CODE
 , pxl.PROC_DATE
 , pxl.PROC_PERF_PROV_ID
 , hsp.INIT_CODING_DATE
 , nvl(nvl(hsp.INIT_CODING_DATE, hsp.CODING_DATETIME), hsp.RECORD_CREATE_DATE) as tentativeSourceDate
 , enc1.PAT_ENC_CSN_ID
 , to_char(to_number(pxl.HSP_ACCOUNT_ID)) as NativeAcctNumID
 , to_char(to_number(enc1.PAT_ENC_CSN_ID)) as NativeEncounterID
 , pxl.PROC_PERF_PROV_ID as NativeProviderID
 , pxl.LINE as Icd10sxPos
 , enc1.LAST_MODIFIED_DATE
FROM {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_PX_LIST') }} pxl
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc1 ON enc1.HSP_ACCOUNT_ID = pxl.HSP_ACCOUNT_ID
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.HSP_ACCOUNT_ID = pxl.HSP_ACCOUNT_ID
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CL_ICD_PX') }} px ON px.ICD_PX_ID = pxl.FINAL_ICD_PX_ID
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_IP_DATA_STORE') }} ids ON ids.EPT_CSN = enc1.PAT_ENC_CSN_ID
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_OR_LOG') }} ol ON ol.INPATIENT_DATA_ID = ids.INPATIENT_DATA_ID
JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt_adm ON adt_adm.EVENT_ID = enc1.OP_ADM_EVENT_ID AND adt_adm.DELETE_TIME IS NULL AND adt_adm.PAT_CLASS_C = 106
WHERE  (ol.PAT_TYPE_C = 106 OR enc1.HOSP_SERV_C IS NOT NULL )
and  (
		  enc1.HOSP_DISCH_TIME IS NULL
		  OR enc1.HOSP_DISCH_TIME >= to_date('01/30/2016 00:00:00', 'mm/dd/yyyy hh24:mi:ss')
		  )
		  and  (enc1.HSP_ACCOUNT_ID is not null and enc1.PAT_ID is not null) -- mandatory check

) ,

amsurgicd10sx_for_joiner_2 as (
	select  AmbSurg_Icd10sx_ID as lkp_AmbSurgIcd10sxID,
	Icd10sx_Pos,
	Native_AmbSurg_ID,
	update_Key as lkp_UpdateKey,
	ETL_DELETE_DTTM as lkp_ETL_DELETE_DTTM,
	ETL_DELETE_FLG as lkp_ETL_DELETE_FLG	from {{ this }} 
	where data_source_name='EPIC'
),
amsurgicd10sx_as_lkp_joiner as (
	select src_1.*,
			src_2.lkp_AmbSurgIcd10sxID,
			src_2.lkp_UpdateKey,
			src_2.lkp_ETL_DELETE_DTTM,
			src_2.lkp_ETL_DELETE_FLG,
			src_3.ambsurg_id,
			src_4.ICD10_SX_ID,
			src_5.Provider_Id
			from hsp_acct_cpt_codes src_1
			
			left join amsurgicd10sx_for_joiner_2 src_2
			on src_2.Native_AmbSurg_ID = src_1.NativeEncounterID AND src_2.Icd10sx_Pos = src_1.Icd10sxPos
			
			left join {{ source('helix_analytics_de_proj_cdw','FACT_AMBSURG_ENCOUNTER') }} src_3
			on src_3.Native_AmbSurg_ID = src_1.NativeEncounterID
			
			left join {{ source('helix_analytics_de_proj_cdw','DIM_ICD10SX') }} src_4
			on src_4.ICD10_SX_CODE = src_1.PX_CODE
			
			left join {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }} src_5
			on src_5.Native_Provider_Id = src_1.NativeProviderId
	
) ,

joiner2 as (

	select tbl1.AmbSurgIcd10sxID_del,tbl2.*,
		--IIF(isnull(in_AmbSurgIcd10sxID_del)=FALSE and isnull(lkp_AmbSurgIcd10sxID)=TRUE,'Y','N')
		case when AmbSurgIcd10sxID_del is not null and lkp_AmbSurgIcd10sxID is null then 'Y'
		else 'N' end as ETL_DELETE_FLG
		--'35' as NATIVE_CHG_LINE_BILL_SYSTEM_ID
		from joiner1 tbl1
	full outer join amsurgicd10sx_as_lkp_joiner tbl2
	
	on lkp_AmbSurgIcd10sxID = AmbSurgIcd10sxID_del

) ,
final_query as (
select  DISTINCT src_1.ambsurg_id,
		src_1.Icd10sxPos as icd10sx_pos,
		src_1.NativeEncounterID as NATIVE_AMBSURG_ID,
		src_1.ICD10_SX_ID as icd10sx_id,
		src_1.NativeIcd10sxID as Native_Icd10sx_ID,
		src_1.PX_CODE as Icd10sx_Code,
		src_1.PROC_DATE as Procedure_Date,
		src_1.Provider_Id as provider_id,
		src_1.NativeProviderID as Native_Provider_ID,
		null as Anesthesia_ID,
		null as Native_Anesthesia_ID,
		null as Tissue_ID,
		null as Native_Tissue_ID,
		src_1.INIT_CODING_DATE as Source_Date,
		src_1.tentativeSourceDate,
		src_1.NativeAcctNumID as Native_Acct_Num_ID,
		src_1.ETL_DELETE_FLG,
		case when src_1.ETL_DELETE_FLG='Y' and src_1.lkp_ETL_DELETE_DTTM is null then current_date()
				when src_1.ETL_DELETE_FLG='Y' and src_1.lkp_ETL_DELETE_DTTM is not null then src_1.lkp_ETL_DELETE_DTTM
				else NULL end as ETL_DELETE_DTTM ,
		src_1.AmbSurgIcd10sxID_del,
		src_1.LAST_MODIFIED_DATE
		from joiner2 src_1
) 
select 'AMBSURG' as ENCOUNTER_TYPE ,
     HELIX_DB_STG_DEV.STG_CLINICAL.SEQ_ICD10DXID.NEXTVAL AS AMBSURG_ICD10SX_ID,
    AMBSURG_ID ,
    ICD10SX_POS ,
    NATIVE_AMBSURG_ID ,
    ICD10SX_ID ,
    NATIVE_ICD10SX_ID ,
    ICD10SX_CODE ,
    PROCEDURE_DATE,
    PROVIDER_ID ,
    NATIVE_PROVIDER_ID ,
    ANESTHESIA_ID ,
    NATIVE_ANESTHESIA_ID ,
    TISSUE_ID ,
    NATIVE_TISSUE_ID ,
    SOURCE_DATE ,
	MD5(RTRIM(ambsurg_id || '~' || icd10sx_pos || '~' || NATIVE_AMBSURG_ID || '~' || icd10sx_id || '~' || Native_Icd10sx_ID || '~' || Icd10sx_Code || '~' || Procedure_Date || '~' || provider_id || '~' || Native_Provider_ID || '~' || Anesthesia_ID || '~' || Native_Anesthesia_ID || '~' || Tissue_ID || '~' || Native_Tissue_ID || '~' || Native_Acct_Num_ID || '~' || ETL_DELETE_FLG || '~' || ETL_DELETE_DTTM || '~' || AmbSurgIcd10sxID_del,'~'))  AS UPDATE_KEY ,
    NATIVE_ACCT_NUM_ID ,
    ETL_DELETE_FLG,
    ETL_DELETE_DTTM ,
	'EPIC' AS DATA_SOURCE_NAME,
    LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
		
 from final_query 
 
 {% if is_incremental() %}
    WHERE final_query.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLINICAL_AMBSURG_ICD10SX.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}