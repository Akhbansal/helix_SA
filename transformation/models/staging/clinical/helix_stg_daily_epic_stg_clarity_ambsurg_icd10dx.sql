--Model to load incremental data to STG_CLINICAL_AMBSURG_ICD10DX
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_AMBSURG_ICD10DX',
    unique_key=['ICD10DX_POS','NATIVE_AMBSURG_ID','DIAGNOSIS_TYPE_ID','ICD10DX_CODE'],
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

with ambsurgicd10dxid_hb as (
		SELECT DISTINCT hsp.HSP_ACCOUNT_ID
		 , dxl.LINE as Icd10dxPos
		 , dxl.DX_ID
		 , edg.CURRENT_ICD10_LIST as Icd10DxCode
		 , hsp.INIT_CODING_DATE
		 , nvl(nvl(hsp.INIT_CODING_DATE, hsp.CODING_DATETIME), hsp.RECORD_CREATE_DATE) as tentativeSourceDate
		 , to_char(dxl.FINAL_DX_POA_C) AS FINAL_DX_POA_C
		 , dxl.FINAL_DX_SOI_C
		 , dxl.FINAL_DX_ROM_C
		 , enc1.PAT_ENC_CSN_ID
		 , enc1.LAST_MODIFIED_DATE

		FROM {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_DX_LIST') }} dxl
		INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc1 ON enc1.HSP_ACCOUNT_ID = dxl.HSP_ACCOUNT_ID
		INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_IP_DATA_STORE') }} ids ON ids.EPT_CSN = enc1.PAT_ENC_CSN_ID
		INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_OR_LOG') }} ol ON ol.INPATIENT_DATA_ID = ids.INPATIENT_DATA_ID
		INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON enc1.HSP_ACCOUNT_ID = hsp.HSP_ACCOUNT_ID
		LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_ACCT_BASECLS_HA') }} bc ON hsp.ACCT_BASECLS_HA_C = bc.ACCT_BASECLS_HA_C
		LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_PAT_CLASS') }} pc ON pc.ADT_PAT_CLASS_C = hsp.ACCT_CLASS_HA_C
		LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} edg ON edg.DX_ID = dxl.DX_ID

		JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt_adm ON adt_adm.EVENT_ID = enc1.OP_ADM_EVENT_ID AND adt_adm.DELETE_TIME IS NULL AND adt_adm.PAT_CLASS_C = 106
		WHERE  (ol.PAT_TYPE_C = 106 OR enc1.HOSP_SERV_C IS NOT NULL )
		and  (
		  enc1.HOSP_DISCH_TIME IS NULL
		  OR enc1.HOSP_DISCH_TIME >= to_date('01/30/2016 00:00:00', 'mm/dd/yyyy hh24:mi:ss')
		  )
		and (enc1.HSP_ACCOUNT_ID is not null and enc1.PAT_ID is not null)

		UNION ALL

		SELECT DISTINCT hsp.HSP_ACCOUNT_ID
		 , dxl.LINE Icd10dxPos
		 , dxl.ADMIT_DX_ID
		 , edg.CURRENT_ICD10_LIST as Icd10DxCode
		 , hsp.INIT_CODING_DATE 
		 , nvl(nvl(hsp.INIT_CODING_DATE, hsp.CODING_DATETIME), hsp.RECORD_CREATE_DATE) as tentativeSourceDate
		 , '!' AS FINAL_DX_POA_C
		 , NULL AS FINAL_DX_SOI_C
		 , NULL AS FINAL_DX_ROM_C
		 , enc1.PAT_ENC_CSN_ID
		 , enc1.LAST_MODIFIED_DATE
		 
		FROM {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_ADMIT_DX') }} dxl
		INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc1 ON enc1.HSP_ACCOUNT_ID = dxl.HSP_ACCOUNT_ID
		INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_IP_DATA_STORE') }} ids ON ids.EPT_CSN = enc1.PAT_ENC_CSN_ID
		INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_OR_LOG') }} ol ON ol.INPATIENT_DATA_ID = ids.INPATIENT_DATA_ID
		INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON enc1.HSP_ACCOUNT_ID = hsp.HSP_ACCOUNT_ID
		LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_ACCT_BASECLS_HA') }} bc ON hsp.ACCT_BASECLS_HA_C = bc.ACCT_BASECLS_HA_C
		LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} edg ON edg.DX_ID = dxl.ADMIT_DX_ID
		LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_ACCT_BASECLS_HA') }} ba ON ba.ACCT_BASECLS_HA_C = hsp.ACCT_BASECLS_HA_C
		JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt_adm ON adt_adm.EVENT_ID = enc1.OP_ADM_EVENT_ID AND adt_adm.DELETE_TIME IS NULL AND adt_adm.PAT_CLASS_C = 106
		WHERE  (ol.PAT_TYPE_C = 106 OR enc1.HOSP_SERV_C IS NOT NULL )
		and  (
		  enc1.HOSP_DISCH_TIME IS NULL
		  OR enc1.HOSP_DISCH_TIME >= to_date('01/30/2016 00:00:00', 'mm/dd/yyyy hh24:mi:ss')
		  )
		and (enc1.HSP_ACCOUNT_ID is not null and enc1.PAT_ID is not null)
	  )
,
ambsurgicd10dxid_hb_fnl as (
	select hb.*,
	to_char(to_number(PAT_ENC_CSN_ID)) as NativeEncounterID,
	case when FINAL_DX_POA_C='!' then 'A'
		when Icd10dxPos=1 then 'P'
		else 'S' end as NativeDiagnosisTypeID,
	to_char(to_number(DX_ID)) as NativeIcd10dxID,
	to_char(to_number(FINAL_DX_SOI_C)) as NativeSeverityOfIllnessID,
	to_char(to_number(FINAL_DX_ROM_C)) as NativeRiskOfMortalityID,
	to_char(to_number(HSP_ACCOUNT_ID)) as NativeAcctNumID
	
	from ambsurgicd10dxid_hb hb
),
  pat_enc_hsp_1 as (

SELECT DISTINCT enc1.PAT_ENC_CSN_ID,
		to_char(to_number(enc1.PAT_ENC_CSN_ID)) as NativeAmbSurgID
FROM {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_DX_LIST') }} dxl
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc1 ON enc1.HSP_ACCOUNT_ID = dxl.HSP_ACCOUNT_ID
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_IP_DATA_STORE') }} ids ON ids.EPT_CSN = enc1.PAT_ENC_CSN_ID
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_OR_LOG') }} ol ON ol.INPATIENT_DATA_ID = ids.INPATIENT_DATA_ID
INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON enc1.HSP_ACCOUNT_ID = hsp.HSP_ACCOUNT_ID
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_ACCT_BASECLS_HA') }} bc ON hsp.ACCT_BASECLS_HA_C = bc.ACCT_BASECLS_HA_C
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_PAT_CLASS') }} pc ON pc.ADT_PAT_CLASS_C = hsp.ACCT_CLASS_HA_C
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} edg ON edg.DX_ID = dxl.DX_ID
JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt_adm ON adt_adm.EVENT_ID = enc1.OP_ADM_EVENT_ID AND adt_adm.DELETE_TIME IS NULL AND adt_adm.PAT_CLASS_C = 106
WHERE  (ol.PAT_TYPE_C = 106 OR enc1.HOSP_SERV_C IS NOT NULL )
and  (
  enc1.HOSP_DISCH_TIME IS NULL
  OR enc1.HOSP_DISCH_TIME >= to_date('01/30/2016 00:00:00', 'mm/dd/yyyy hh24:mi:ss')
  )
and   (enc1.HSP_ACCOUNT_ID is not null and enc1.PAT_ID is not null)

union
 
SELECT DISTINCT   pe.PAT_ENC_CSN_ID,
		to_char(to_number(pe.PAT_ENC_CSN_ID)) as NativeAmbSurgID
FROM --$$clrmmcust_schema.CDC_HSP_ACCT_DX_LIST cr                                                  -- EPIC Upgrade 7-20-2020, CR_STAT_ALTER Replacement
	{{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_DX_LIST') }} h
 LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} pe --ON pe.HSP_ACCOUNT_ID=cr.HSP_ACCOUNT_ID
 --LEFT JOIN   
 ON h.HSP_ACCOUNT_ID=pe.HSP_ACCOUNT_ID
--WHERE h.HSP_ACCOUNT_ID IS NULL
	where  (pe.HSP_ACCOUNT_ID is not null and pe.PAT_ID is not null)
),

 amsurgicd10dx_for_joiner_1 as (

	select AmbSurg_Icd10dx_ID,Icd10dx_Pos,Native_AmbSurg_ID from {{ this }} --stg_clinical_ambsurg_icd10dx 
	where DATA_SOURCE_NAME='EPIC' and ETL_DELETE_FLG='N' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='35'  -- these filters mentioned in mapping for source table
),

joiner1 as (

		select src_1.AmbSurg_Icd10dx_ID as AmbSurgIcd10dxID_del from amsurgicd10dx_for_joiner_1 src_1
	join pat_enc_hsp_1 src_2 
	on src_2.NativeAmbSurgID = src_1.Native_AmbSurg_ID

),
 amsurgicd10dx_for_lkp_joiner as (

	select  AmbSurg_Icd10dx_ID as lkp_AmbSurgIcd10dxID,
	Icd10dx_Pos,
	Native_AmbSurg_ID,
	Native_Diagnosis_Type_ID,
	update_Key as lkp_UpdateKey,
	ETL_DELETE_DTTM as lkp_ETL_DELETE_DTTM,
	ETL_DELETE_FLG as lkp_ETL_DELETE_FLG	
	from {{ this }}--stg_clinical_ambsurg_icd10dx 
	where DATA_SOURCE_NAME='EPIC' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='35'  -- these filters mentioned in mapping for source table
) ,

lkp_joiner as (
	select src_1.*,
			src_2.lkp_AmbSurgIcd10dxID,
			src_2.lkp_UpdateKey,
		   	src_2.lkp_ETL_DELETE_DTTM,
			src_2.lkp_ETL_DELETE_FLG,
			src_3.NATIVE_AMBSURG_ID as AMBSURG_ID,
			src_4.ICD10DX_ID,
			src_5.DIAGNOSIS_TYPE_ID,
			src_6.NATIVE_ILLNESS_SEVERITY_ID as ILLNESS_SEVERITY_ID,
			src_7.MORTALITY_RISK_ID

			
			from ambsurgicd10dxid_hb_fnl src_1
	left join amsurgicd10dx_for_lkp_joiner src_2
	on src_2.Native_AmbSurg_ID = src_1.NativeEncounterID 
	AND src_1.Icd10dxPos = src_2.Icd10dx_Pos 
	AND src_1.NativeDiagnosisTypeID = src_2.Native_Diagnosis_Type_ID
   
	left join {{ source('helix_analytics_de_proj_cdw','FACT_AMBSURG_ENCOUNTER') }} src_3
	on src_3.NATIVE_AMBSURG_ID = src_1.NativeEncounterID
	
	left join {{ source('helix_analytics_de_proj_cdw','DIM_ICD10DX') }} src_4
	on src_4.ICD10DX_CODE_DECIMAL = src_1.Icd10DxCode
	
	left join {{ source('helix_analytics_de_proj_cdw','DIM_DIAGNOSIS_TYPE') }} src_5 
	on src_5.NATIVE_DIAGNOSIS_TYPE_ID = src_1.NativeDiagnosisTypeID
	
	left join {{ source('helix_analytics_de_proj_cdw','DIM_ILLNESS_SEVERITY') }} src_6 
	on src_6.NATIVE_ILLNESS_SEVERITY_ID = src_1.NativeSeverityOfIllnessID
	
	left join {{ source('helix_analytics_de_proj_cdw','DIM_MORTALITY_RISK') }} src_7 
	on src_7.NATIVE_MORTALITY_RISK_ID = src_1.NativeRiskOfMortalityID
	
	
),

joiner2 as (

	select tbl1.*,tbl2.*,
		case when AmbSurgIcd10dxID_del is not null and lkp_AmbSurgIcd10dxID is null then 'Y'
		else 'N' end as ETL_DELETE_FLG,
		'35' as NATIVE_CHG_LINE_BILL_SYSTEM_ID
		from joiner1 tbl1
	full outer join lkp_joiner tbl2
	on lkp_AmbSurgIcd10dxID = AmbSurgIcd10dxID_del
),
 final_query as (

select  distinct src_1.ambsurg_id as ambsurg_id,
		src_1.Icd10dxPos as Icd10dx_Pos,
		src_1.NativeEncounterID as NATIVE_AMBSURG_ID,
		src_1.ICD10DXCODE as ICD10DX_CODE ,
		src_1.ICD10DX_ID as Icd10dx_ID,		
		src_1.NATIVEICD10DXID as NATIVE_ICD10DX_ID,
		src_1.DIAGNOSIS_TYPE_ID as DIAGNOSIS_TYPE_ID ,
		src_1.NativeDiagnosisTypeID as Native_Diagnosis_Type_ID,
		null as bPOA, -- no mapping in  informatica 
		src_1.INIT_CODING_DATE as source_date,
		src_1.ILLNESS_SEVERITY_ID as ILLNESS_SEVERITY_ID,
		src_1.NATIVESEVERITYOFILLNESSID as NATIVE_ILLNESS_SEVERITY_ID, 
		src_1.MORTALITY_RISK_ID as MORTALITY_RISK_ID, 
		src_1.NATIVERISKOFMORTALITYID as NATIVE_MORTALITY_RISK_ID ,
		src_1.NATIVEACCTNUMID as NATIVE_ACCT_NUM_ID ,
		src_1.ETL_DELETE_FLG,
	   	case when src_1.ETL_DELETE_FLG='Y' and src_1.lkp_ETL_DELETE_DTTM is null then current_date
				when src_1.ETL_DELETE_FLG='Y' and src_1.lkp_ETL_DELETE_DTTM is not null then src_1.lkp_ETL_DELETE_DTTM
	   			else NULL end as ETL_DELETE_DTTM ,
		
		src_2.BILLING_SYSTEM_ID as CHARGE_LINE_BILLING_SYSTEM_ID,
		src_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
		null as NATIVE_TRANSACTION_ID, -- no mapping in informatica
		src_1.AmbSurgIcd10dxID_del,
		
		src_1.LAST_MODIFIED_DATE--,
    --
	
		from joiner2 src_1
		left join {{ source('helix_analytics_de_proj_cdw','DIM_CHARGE_BILLING_SYSTEM') }} src_2
		on src_2.NATIVE_BILLING_SYSTEM_ID = src_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID

)
select 
	'AMBSURG' as ENCOUNTER_TYPE,
	HELIX_DB_STG_DEV.STG_CLINICAL.SEQ_ICD10DXID.NEXTVAL AS AMBSURG_ICD10DX_ID,
    AMBSURG_ID ,
    ICD10DX_POS ,
    NATIVE_AMBSURG_ID ,
    ICD10DX_CODE ,
    ICD10DX_ID ,
    NATIVE_ICD10DX_ID ,
    DIAGNOSIS_TYPE_ID ,
    NATIVE_DIAGNOSIS_TYPE_ID ,
    BPOA ,
    SOURCE_DATE ,
	MD5(RTRIM(AMBSURG_ID || '~' || Icd10dx_Pos || '~' || NATIVE_AMBSURG_ID || '~' || ICD10DX_CODE || '~' || Icd10dx_ID || '~' || NATIVE_ICD10DX_ID || '~' || DIAGNOSIS_TYPE_ID || '~' || Native_Diagnosis_Type_ID || '~' || bpoa || '~' || ILLNESS_SEVERITY_ID || '~' || NATIVE_ILLNESS_SEVERITY_ID || '~' || MORTALITY_RISK_ID || '~' || NATIVE_MORTALITY_RISK_ID || '~' || NATIVE_ACCT_NUM_ID || '~' || ETL_DELETE_FLG || '~' || ETL_DELETE_DTTM || '~' || AmbSurgIcd10dxID_del,'~'))  AS UPDATE_KEY,	
	ILLNESS_SEVERITY_ID ,
    NATIVE_ILLNESS_SEVERITY_ID ,
    MORTALITY_RISK_ID ,
    NATIVE_MORTALITY_RISK_ID ,
    NATIVE_ACCT_NUM_ID ,
    ETL_DELETE_FLG ,
    ETL_DELETE_DTTM ,
    CHARGE_LINE_BILLING_SYSTEM_ID ,
    NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
    NATIVE_TRANSACTION_ID ,
    'BILLING_HB' as DIAGNOSIS_SOURCE,
	'EPIC' AS DATA_SOURCE_NAME,
	LAST_MODIFIED_DATE,
	{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
	from final_query 
    
{% if is_incremental() %}
    WHERE final_query.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLINICAL_AMBSURG_ICD10DX.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}