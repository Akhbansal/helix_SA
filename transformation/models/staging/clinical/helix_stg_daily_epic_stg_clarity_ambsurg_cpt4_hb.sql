--Model to load incremental data to STG_CLINICAL_AMBSURG_CPT4_HB
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_AMBSURG_CPT4_HB',
    unique_key=['NATIVE_AMBSURG_ID','CPT4_POS','CPT4_ID','CPT4_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_HSP_ACCT_CPT_CODES'),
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

with amsurgcpt4_for_joiner_1 as (

	select AMBSURG_CPT4_ID,CPT4_POS,NATIVE_AMBSURG_ID from {{ this }}
	where DATA_SOURCE_NAME='EPIC' and ETL_DELETE_FLG='N' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='35'  -- these filters mentioned in mapping for source table
),
pat_enc_hsp_1 as (

SELECT DISTINCT pe.PAT_ENC_CSN_ID, 
			'D' as DeleteRecord,
			to_char(to_number(pe.PAT_ENC_CSN_ID)) as NativeAmbSurgId
FROM  {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_CPT_CODES') }} h 
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC')}} pe ON pe.HSP_ACCOUNT_ID=h.HSP_ACCOUNT_ID
 WHERE (pe.HSP_ACCOUNT_ID is not null and pe.PAT_ID is not null)

UNION

SELECT DISTINCT enc1.PAT_ENC_CSN_ID, 
				NULL as DeleteRecord,
				to_char(to_number(enc1.PAT_ENC_CSN_ID)) as NativeAmbSurgId
	FROM {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_CPT_CODES') }} ht
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT')}} hsp ON hsp.HSP_ACCOUNT_ID = ht.HSP_ACCOUNT_ID
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc1 ON enc1.HSP_ACCOUNT_ID = ht.HSP_ACCOUNT_ID
left JOIN {{ source('helix_analytics_de_proj_raw','RAW_IP_DATA_STORE') }} ids ON ids.EPT_CSN = enc1.PAT_ENC_CSN_ID
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_OR_LOG') }} ol ON ol.INPATIENT_DATA_ID = ids.INPATIENT_DATA_ID AND ol.PAT_TYPE_C = 106
JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt_adm ON adt_adm.EVENT_ID = enc1.OP_ADM_EVENT_ID AND adt_adm.DELETE_TIME IS NULL AND adt_adm.PAT_CLASS_C = 106
WHERE (ol.PAT_TYPE_C = 106 OR enc1.HOSP_SERV_C IS NOT NULL )
 and  (
  enc1.HOSP_DISCH_TIME IS NULL
  OR enc1.HOSP_DISCH_TIME >= to_date('01/30/2016 00:00:00', 'mm/dd/yyyy hh24:mi:ss')
   )
AND (enc1.HSP_ACCOUNT_ID is not null and enc1.PAT_ID is not null)
),

joiner1 as (

	select src_1.AMBSURG_CPT4_ID as AmbSurgCpt4ID_del,
			src_2.DeleteRecord 
		from amsurgcpt4_for_joiner_1 src_1
	join pat_enc_hsp_1 src_2 
	on src_2.NativeAmbSurgID = src_1.Native_AmbSurg_ID

),
hsp_acct_cpt_codes as (
SELECT DISTINCT ht.HSP_ACCOUNT_ID
 , ht.LINE as Cpt4Pos
 , ht.CPT_CODE as Cpt4Code
 , ht.CPT_CODE_DATE
 , ht.CPT_PERF_PROV_ID
 , hsp.INIT_CODING_DATE
 , enc1.PAT_ENC_CSN_ID
 , to_char(to_number(ht.HSP_ACCOUNT_ID)) as NativeAcctNumID
 , to_char(to_number(enc1.PAT_ENC_CSN_ID)) as NativeEncoutnerID
 , ht.CPT_PERF_PROV_ID as NativeProviderId
 , ht.LAST_MODIFIED_DATE
 
FROM {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_CPT_CODES') }} ht
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.HSP_ACCOUNT_ID = ht.HSP_ACCOUNT_ID
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc1 ON enc1.HSP_ACCOUNT_ID = ht.HSP_ACCOUNT_ID
left JOIN {{ source('helix_analytics_de_proj_raw','RAW_IP_DATA_STORE') }} ids ON ids.EPT_CSN = enc1.PAT_ENC_CSN_ID
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_OR_LOG') }} ol ON ol.INPATIENT_DATA_ID = ids.INPATIENT_DATA_ID AND ol.PAT_TYPE_C = 106

JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt_adm ON adt_adm.EVENT_ID = enc1.OP_ADM_EVENT_ID AND adt_adm.DELETE_TIME IS NULL AND adt_adm.PAT_CLASS_C = 106
WHERE (ol.PAT_TYPE_C = 106 OR enc1.HOSP_SERV_C IS NOT NULL )
and  (
  enc1.HOSP_DISCH_TIME IS NULL
  OR enc1.HOSP_DISCH_TIME >= to_date('01/30/2016 00:00:00', 'mm/dd/yyyy hh24:mi:ss')
   )
and (enc1.HSP_ACCOUNT_ID is not null and enc1.PAT_ID is not null)

),
amsurgcpt4_for_joiner_2 as (
	select  AmbSurg_Cpt4_ID as lkp_AmbSurgCpt4ID,
	Cpt4_Pos,
	Native_AmbSurg_ID,
	update_Key as lkp_UpdateKey,
	ETL_DELETE_DTTM as lkp_ETL_DELETE_DTTM,
	ETL_DELETE_FLG as lkp_ETL_DELETE_FLG	from {{ this }} 
	where DATA_SOURCE_NAME='EPIC' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='35'
),
amsurgcpt4_as_lkp_joiner as (
	select src_1.*,
			src_2.lkp_AmbSurgCpt4ID,
			src_2.lkp_UpdateKey,
			src_2.lkp_ETL_DELETE_DTTM,
			src_2.lkp_ETL_DELETE_FLG,
			src_3.ambsurg_id,
			src_4.CPT4_ID_SK,
			src_5.Provider_Id
			from hsp_acct_cpt_codes src_1
			
			left join amsurgcpt4_for_joiner_2 src_2
			on src_2.Native_AmbSurg_ID = src_1.NativeEncoutnerID AND src_2.Cpt4_Pos = src_1.Cpt4Pos
			
			left join {{ source('helix_analytics_de_proj_cdw','FACT_AMBSURG_ENCOUNTER') }} src_3
			on src_3.Native_AmbSurg_ID = src_1.NativeEncoutnerID
			
			left join {{ source('helix_analytics_de_proj_cdw','DIM_CPT4') }} src_4
			on src_4.CPT4_CODE = src_1.Cpt4Code
			
			left join {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }} src_5
			on src_5.NATIVE_PROVIDER_ID = src_1.NativeProviderId
	
),
joiner2 as (

	select tbl1.*,tbl2.*,
		case when AmbSurgCpt4ID_del is not null and lkp_AmbSurgCpt4ID is null then 'Y'
		else 'N' end as ETL_DELETE_FLG,
		'35' as NATIVE_CHG_LINE_BILL_SYSTEM_ID
		from joiner1 tbl1
	full outer join amsurgcpt4_as_lkp_joiner tbl2
	on lkp_AmbSurgCpt4ID = AmbSurgCpt4ID_del

),
final_query as (
select  src_1.ambsurg_id,
		src_1.NativeEncoutnerID as NATIVE_AMBSURG_ID,
		src_1.Cpt4Pos as Cpt4_Pos,
		src_1.CPT4_ID_SK as Cpt4_ID,
		src_1.Cpt4Code as Native_Cpt4_ID,	
		src_1.Cpt4Code as Native_Cpt4_Code,		
		src_1.Cpt4Code as cpt4_code,
		src_1.CPT_CODE_DATE as Procedure_Date ,
		src_1.Provider_Id as Provider_Id,
		src_1.NativeProviderId as native_provider_id, 
		src_1.INIT_CODING_DATE as source_date,
		src_1.NativeAcctNumID as Native_Acct_Num_ID,
		src_1.ETL_DELETE_FLG,
		case when src_1.ETL_DELETE_FLG='Y' and src_1.lkp_ETL_DELETE_DTTM is null then current_date()
				when src_1.ETL_DELETE_FLG='Y' and src_1.lkp_ETL_DELETE_DTTM is not null then src_1.lkp_ETL_DELETE_DTTM
				else NULL end as ETL_DELETE_DTTM ,
		src_2.BILLING_SYSTEM_ID as CHARGE_LINE_BILLING_SYSTEM_ID,
		src_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
		null as NATIVE_TRANSACTION_ID,
		src_1.LAST_MODIFIED_DATE,
		src_1.AmbSurgCpt4ID_del
	
		from joiner2 src_1
		left join {{ source('helix_analytics_de_proj_cdw','DIM_CHARGE_BILLING_SYSTEM') }} src_2
		on src_2.NATIVE_BILLING_SYSTEM_ID = src_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID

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
	 MD5(RTRIM(AMBSURG_ID || '~' || NATIVE_AMBSURG_ID || '~' || CPT4_POS || '~' || CPT4_ID || '~' || NATIVE_CPT4_CODE || '~' || CPT4_CODE || '~' || PROCEDURE_DATE || '~' || PROVIDER_ID || '~' || NATIVE_PROVIDER_ID || '~' || NATIVE_ACCT_NUM_ID || '~' || 'EPIC' || '~' || CHARGE_LINE_BILLING_SYSTEM_ID || '~' || NATIVE_TRANSACTION_ID || '~' || ETL_DELETE_FLG || '~' || ETL_DELETE_DTTM || '~' || AMBSURGCPT4ID_DEL,'~'))  AS UPDATE_KEY ,
	 ETL_DELETE_FLG,
	 ETL_DELETE_DTTM,
	 CHARGE_LINE_BILLING_SYSTEM_ID,
	 NATIVE_CHG_LINE_BILL_SYSTEM_ID,
	 NATIVE_TRANSACTION_ID,
	 'EPIC' AS DATA_SOURCE_NAME,
    LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
	
	 from final_query  
	 
{% if is_incremental() %}
    WHERE final_query.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLINICAL_AMBSURG_CPT4_HB.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	 