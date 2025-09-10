--Model to load incremental data from FACT_AMBSURG_ENCOUNTER
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='FACT_AMBSURG_ENCOUNTER',
    unique_key=['NATIVE_AMBSURG_ID'],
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
 
WITH BASE_QUERY AS (

	SELECT DISTINCT 

	enc1.PAT_ENC_CSN_ID
	 , pat.PAT_MRN_ID
	 , enc1.PAT_ID
	 , enc1.HSP_ACCOUNT_ID
	 , enc1.HOSP_ADMSN_TIME	
	 , enc1.HOSP_DISCH_TIME
	 , enc1.HOSP_SERV_C
	 , enc1.HOSPITAL_AREA_ID
	 , enc1.DISCH_DISP_C
	 , pat.BIRTH_DATE
	 , acct.PRIMARY_PLAN_ID
	 , acct.PRIMARY_PAYOR_ID
	 , enc1.ADMISSION_PROV_ID
	 , enc1.ADMIT_SOURCE_C
	 , enc1.DISCHARGE_PROV_ID
	 , adt_disch.DEPARTMENT_ID AS DISCH_DEPARTMENT_ID
	 , adt_adm.PAT_SERVICE_C
	 , adt_adm.DEPARTMENT_ID AS ADM_DEPARTMENT_ID
	 , enc1.ADT_PAT_CLASS_C
	 , acct.ACCT_CLASS_HA_C
	 , adt_adm_dep.PARENT_HOSP_ID
	 , h2.ADM_SRC_POS_ID
	 , h2.DIS_DEST_POS_ID
	 , enc1.CONTACT_DATE
	, acct.COVERAGE_ID
	,enc1.LAST_MODIFIED_DATE

	FROM {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc1 
	left JOIN {{ source('helix_analytics_de_proj_raw','RAW_IP_DATA_STORE') }} ids ON ids.EPT_CSN = enc1.PAT_ENC_CSN_ID
	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_OR_LOG') }} ol ON ol.INPATIENT_DATA_ID = ids.INPATIENT_DATA_ID AND ol.PAT_TYPE_C = 106
	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_EPI_STATUS') }} es ON es.EPI_STATUS_C = ids.RECORD_STATUS_C
	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_OR_STATUS') }} os ON os.STATUS_C = ol.STATUS_C
	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP_2') }} h2 ON h2.PAT_ENC_CSN_ID = enc1.PAT_ENC_CSN_ID

	--LEFT JOIN $$clrmmcust_schema.CDC_PAT_ENC_HSP cr ON cr.PAT_ENC_CSN_ID = to_char(enc1.PAT_ENC_CSN_ID)       
	INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat ON enc1.PAT_ID = pat.PAT_ID
	INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} acct ON enc1.HSP_ACCOUNT_ID = acct.HSP_ACCOUNT_ID
	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt_disch ON enc1.DIS_EVENT_ID = adt_disch.EVENT_ID
	 AND adt_disch.DELETE_TIME IS NULL

	INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt_adm ON adt_adm.EVENT_ID = enc1.OP_ADM_EVENT_ID
	 AND adt_adm.DELETE_TIME IS NULL
	 AND adt_adm.PAT_CLASS_C = 106

	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_DEP_3') }} adt_adm_dep ON adt_adm_dep.DEPARTMENT_ID = adt_adm.DEPARTMENT_ID
	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_DISCH_DISP') }} dd ON dd.DISCH_DISP_C = enc1.DISCH_DISP_C

	--LEFT JOIN HSP_ACCT_LAST_UPDATE lu on lu.HSP_ACCOUNT_ID=enc1.HSP_ACCOUNT_ID

	WHERE  (ol.PAT_TYPE_C = 106 OR enc1.HOSP_SERV_C IS NOT NULL )
	and  (
	  enc1.HOSP_DISCH_TIME IS NULL
	  OR enc1.HOSP_DISCH_TIME >= to_date('01/30/2016 00:00:00', 'mm/dd/yyyy hh24:mi:ss')
	  )
	 -- and enc1.PAT_ID = 'Z2642042' 
	 and (pat.PAT_MRN_ID is not null and enc1.HSP_ACCOUNT_ID is not null and enc1.PAT_ID is not null) -- mandatory check 

),
--CDC
/* MIN_LAST_MODFD_TM as(
select min(LAST_MODIFIED_DATE) as LAST_MODIFIED_DATE from (
select max(LAST_MODIFIED_DATE) as LAST_MODIFIED_DATE from 
{{ source("helix_analytics_de_proj_raw", "RAW_PAT_ENC_HSP") }}
union
select max(LAST_MODIFIED_DATE) as LAST_MODIFIED_DATE from 
{{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_ADT") }}
--dim_department, dim_disposition,
)
) */
final_query as (
	SELECT 	DISTINCT 
	
		---ambsurg id will be populated as part of sequence next val using DDL
		(TO_NUMBER(BQ.PAT_ENC_CSN_ID) + 100000000000) as AMBSURG_ID_SK,
		TO_CHAR(TO_NUMBER(BQ.PAT_ENC_CSN_ID)) AS NATIVE_AMBSURG_ID,
		BQ.PAT_ID as PATIENT_ID, --this is to be compared with nativeepicpatientid in PATIENTS table
		BQ.PAT_MRN_ID as MRN,
		NULL AS ACCOUNT_ID,  -- NO MAPPING FOR THE COLUMN ACCTNUMID IN INFORMATICA
		TO_CHAR(TO_NUMBER(BQ.HSP_ACCOUNT_ID)) AS NATIVE_ACCOUNT_NUMBER_ID, -- this conversion might not be required in snowflake
		BQ.HOSP_ADMSN_TIME AS ADMITTED,
		BQ.HOSP_DISCH_TIME AS DISCHARGED,
		
		--IIF(ISNULL(DISCHARGED)=TRUE,DATE_DIFF(TRUNC(SYSDATE),TRUNC(ADMITTED),'D'),DATE_DIFF(TRUNC(DISCHARGED),TRUNC(ADMITTED),'D') ) AS LENGTH_OF_STAY,
		CASE WHEN BQ.HOSP_DISCH_TIME IS NULL THEN (current_date() :: date) - (BQ.HOSP_ADMSN_TIME :: Date)
		ELSE (BQ.HOSP_DISCH_TIME :: date)- (BQ.HOSP_ADMSN_TIME :: date) END AS LENGTH_OF_STAY,
		SERVC.SERVICE_ID AS SERVICE_ID,
		NVL(BQ.HOSP_SERV_C, 0) AS NATIVE_SERVICE_ID,
		FAC_MSTR_ADM_1.FACILITY_ID_SK as FACILITY_ID,
		to_char(to_number(BQ.HOSPITAL_AREA_ID)) as NATIVE_FACILITY_ID,

		DISP.DISPOSITION_ID AS DISPOSITION_ID,
		BQ.DISCH_DISP_C AS NATIVE_DISPOSITION_ID,
		BQ.BIRTH_DATE AS BIRTH_DATE,
		floor(((BQ.HOSP_ADMSN_TIME - BIRTH_DATE)/365.25)) AS IN_AGE,
		ROUND((BQ.HOSP_ADMSN_TIME - BIRTH_DATE)) AS AGE_DAYS,
		
		--decode(isnull(INSURANCE.InsuranceID),TRUE,0,INSURANCE.InsuranceID) as INSURANCE_ID
		case when INSURANCE.INSURANCE_ID is null then 0
		else INSURANCE.INSURANCE_ID end as INSURANCE_ID,
		
		--decode(isnull(in_NativeInsuranceID),TRUE,'0',in_NativeInsuranceID) as native_insurance_id -- to_char(to_bigint(PRIMARY_PLAN_ID)) as in_native_insuarnceid
		case when to_number(PRIMARY_PLAN_ID) is null then 0
		else to_number(PRIMARY_PLAN_ID) end as NATIVE_INSURANCE_ID,
			
		NVL(INSURANCE.IPA_ID, 2) AS IPA_ID,
		NVL(INSURANCE.NATIVE_IPA_ID, 0) AS NATIVE_IPA_ID,
		
		--DECODE(ISNULL(PROV_ADMATT.PROVIDERID),TRUE,1,PROV_ADMATT.PROVIDERID) AS ADMIT_ATTEND_ID,
		NVL(PROV_ADMATT.PROVIDER_ID, 1) AS ADMIT_ATTEND_ID,
		
		--DECODE(ISNULL(BQ.ADMISSION_PROV_ID),TRUE,'0',BQ.ADMISSION_PROV_ID) AS NATIVE_ADMIT_ATTEND_ID,
		NVL(BQ.ADMISSION_PROV_ID, 0) AS NATIVE_ADMIT_ATTEND_ID,
		1 AS ADMIT_HOUSE_STAFF_ID,
		'0' AS NATIVE_ADMIT_HOUSE_STAFF_ID,
		PROV_ADMATT.PROVIDER_ID AS DISCHARGE_ATTEND_ID,
		BQ.DISCHARGE_PROV_ID AS NATIVE_DISCHARGE_ATTEND_ID,
		NULL AS DISCHARGE_HOUSE_STAFF_ID, -- NO MAPPING FOR THE COLUMN IN INFORMATICA
		NULL AS NATIVE_DISCHARGE_HOUSE_STAFF_ID, -- NO MAPPING FOR THE COLUMN IN INFORMATICA
		
		--DECODE(ISNULL(ADM_SRC.ADMITSOURCEID),TRUE,1,ADM_SRC.ADMITSOURCEID) AS ADMIT_SOURCE_ID,
		NVL(ADM_SRC.ADMIT_SOURCE_ID, 1) AS ADMIT_SOURCE_ID,
		BQ.ADMIT_SOURCE_C AS NATIVE_ADMIT_SOURCE_ID,
		BQ.CONTACT_DATE AS SOURCE_DATE,
		REF_AGENCY.REFERRAL_AGENCY_ID_SK AS REFERRAL_AGENCY_ID,
		TO_CHAR(TO_NUMBER(BQ.ADM_SRC_POS_ID)) AS NATIVE_REFERRAL_AGENCY_ID,
		REF_AGENCY_DISCH.REFERRAL_AGENCY_ID_SK AS DISCHARGE_REFERRAL_AGENCY_ID,
		TO_CHAR(TO_NUMBER(BQ.DIS_DEST_POS_ID)) AS NATIVE_DISCHARGE_REFERRAL_AGENCY_ID,
		NULL as  ICD9DX_DISPLAY, -- NO MAPPING FOR THE COLUMN IN INFORMATICA
		--'INFORMATICA' as ETL_PROCESS,
		--'EPIC' as SOURCE_SYSTEM,
		----updatekey to b added
		LKP_PAYOR.PAYOR_ID_SK as PAYOR_ID,
		BQ.PRIMARY_PAYOR_ID AS NATIVE_PAYOR_ID,
		PAT_CLASS.PATIENT_CLASS_ID_SK AS ACCOUNT_CLASS_ID,
		BQ.ACCT_CLASS_HA_C AS NATIVE_ACCOUNT_CLASS_ID,
		FAC_MSTR_ADM.FACILITY_ID_SK AS ADMIT_FACILITY_ID, --not matching with table , sttm has BQ.HOSPITAL_AREA_ID as this facility_id which is also not matching
		TO_CHAR(TO_NUMBER(BQ.PARENT_HOSP_ID)) AS NATIVE_ADMIT_FACILITY_ID,


		--DECODE(ISNULL(NS_ADM.DEPTID),FALSE,NS_ADM.DEPTID,DEPT_ADM.DEPTID)  AS ADMIT_NURSING_STATION_ID,
		/* CASE WHEN NS_ADM.DEPTID IS NOT NULL THEN NS_ADM.DEPTID
		ELSE DEPT_ADM.DEPTID END AS ADMIT_NURSING_STATION_ID, */
		DEPT_ADM.DEPARTMENT_ID_SK  AS ADMIT_NURSING_STATION_ID,

		TO_CHAR(TO_NUMBER(BQ.ADM_DEPARTMENT_ID)) AS NATIVE_ADMIT_NURSING_STATION_ID,
		--CASE WHEN NS_DISCHARGE.DEPTID IS  NOT NULL THEN NS_DISCHARGE.DEPTID
		--ELSE DEPT_DISCH.DEPARTMENT_ID_SK END AS DISCHARGE_NURSING_STATION_ID,
		DEPT_DISCH.DEPARTMENT_ID_SK  AS DISCHARGE_NURSING_STATION_ID,

		TO_CHAR(TO_NUMBER(BQ.DISCH_DEPARTMENT_ID)) AS NATIVE_DISCHARGE_NURSING_STATION_ID,
		--null as OPERATION_TYPE, -- no mapping
		--null as OPERATION_TIMESTAMP, -- no mapping
		COVERAGE.INSURANCE_COVERAGE_ID_SK AS INSURANCE_COVERAGE_ID_SK,
		COVERAGE.NATIVE_COVERAGE_ID AS NATIVE_INSURANCE_COVERAGE_ID,
		BQ.PAT_SERVICE_C as Native_admit_Service_id, -- to be used in updatekey
		BQ.ADT_PAT_CLASS_C as Native_Inpatient_Encounter_Type_ID, -- to be used in updatekey
		--NS_DISCHARGE.NursingStationid as Nursing_Station_id,-- to be used from dim_department
        DEPT_ADM.B_NURSING_STATION as Nursing_Station_id,
		BQ.LAST_MODIFIED_DATE

 from base_query bq
 LEFT JOIN  {{ source('helix_analytics_de_proj_cdw','DIM_INSURANCE_COVERAGE') }} COVERAGE
	ON COVERAGE.NATIVE_COVERAGE_ID = TO_CHAR(TO_NUMBER(BQ.COVERAGE_ID))
	
	LEFT JOIN  {{ source('helix_analytics_de_proj_cdw','DIM_INSURANCE') }}  INSURANCE -- missing IPA_ID, where would it be added in sequence of columns 
	ON INSURANCE.NATIVE_INSURANCE_ID = TO_CHAR(TO_NUMBER(BQ.PRIMARY_PLAN_ID))
	
	LEFT JOIN  {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_SERVICE') }}  SERVC 
	ON SERVC.HOSP_SERV = BQ.HOSP_SERV_C
	
	LEFT JOIN  (select * from {{ source('helix_analytics_de_proj_cdw','DIM_REFERRAL_AGENCY') }} where EPIC_POS_ID is not null) REF_AGENCY
	ON REF_AGENCY.EPIC_POS_ID = TO_CHAR(TO_NUMBER(BQ.ADM_SRC_POS_ID))
	
	LEFT JOIN  {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_DISPOSITION') }}  DISP --needs to be created
	ON DISP.DISCH_DISP_C = BQ.DISCH_DISP_C
	
	LEFT JOIN  {{ source('helix_analytics_de_proj_cdw','DIM_REFERRAL_AGENCY') }}  REF_AGENCY_DISCH
	ON REF_AGENCY_DISCH.EPIC_POS_ID = TO_CHAR(TO_NUMBER(BQ.DIS_DEST_POS_ID))

	LEFT JOIN ( select * from {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT') }} 
	where B_NURSING_STATION is not null )
	DEPT_DISCH -- is dim_department its name, if yes already existing -- dim_department
	ON DEPT_DISCH.DEPARTMENT_ID_SK = TO_CHAR(TO_NUMBER(BQ.DISCH_DEPARTMENT_ID))

	LEFT JOIN (
				SELECT * FROM {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }} --table ddl has to be created

				WHERE PROVIDER_ID IS NOT NULL

			) PROV_ADMATT
	ON PROV_ADMATT.NATIVE_PROVIDER_ID = BQ.ADMISSION_PROV_ID
	AND PROV_ADMATT.NATIVE_PROVIDER_ID = BQ.DISCHARGE_PROV_ID --- WILL ADMISSION PROV ID BE SAME AS DISCHARGE_PROV_ID?
	
	LEFT JOIN  {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_ADMIT_SOURCE') }}  ADM_SRC --ddl to be created
	ON ADM_SRC.ADMIT_SOURCE_C = BQ.ADMIT_SOURCE_C -- ADMIT_SOURCE_C missing in dim_admit_source

	LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT') }}  DEPT_ADM -- to be replaced with its dim table
	ON DEPT_ADM.DEPARTMENT_ID_SK = TO_CHAR(TO_NUMBER(BQ.ADM_DEPARTMENT_ID)) 
	
	LEFT JOIN (

				SELECT * FROM {{ source('helix_analytics_de_proj_cdw','DIM_FACILITY') }} -- table name??
				WHERE NATIVE_EPIC_ID IS NOT NULL
			) FAC_MSTR_ADM
			ON FAC_MSTR_ADM.NATIVE_EPIC_ID = to_char(TO_NUMBER(BQ.PARENT_HOSP_ID)) 

	LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT_CLASS') }} PAT_CLASS -- columns in snowflake are not as sequence in the teams ddl file
	ON PAT_CLASS.NATIVE_PATIENT_CLASS_ID = BQ.ACCT_CLASS_HA_C			
	
	LEFT JOIN (
				SELECT * FROM {{ source('helix_analytics_de_proj_cdw','DIM_FACILITY') }} --dim_facility
				WHERE NATIVE_EPIC_ID IS NOT NULL

			) FAC_MSTR_ADM_1
			ON FAC_MSTR_ADM_1.NATIVE_EPIC_ID = to_char(TO_NUMBER(BQ.HOSPITAL_AREA_ID)) 
			
	LEFT JOIN (
		select * from {{ source('helix_analytics_de_proj_cdw','DIM_PAYOR') }} where DATA_SOURCE_NAME='EPIC'
	)LKP_PAYOR
	on LKP_PAYOR.NATIVE_PAYOR_ID = to_char(TO_NUMBER(BQ.PRIMARY_PAYOR_ID))
	
	)
	SELECT  --HELIX_DB_CDW_DEV.CDW_CLINICAL.SEQ_AMBSURGID.NEXTVAL AS AMBSURG_ID,
    AMBSURG_ID_SK,
NATIVE_AMBSURG_ID,
PATIENT_ID,
MRN,
ACCOUNT_ID,
NATIVE_ACCOUNT_NUMBER_ID,
ADMITTED,
DISCHARGED,
LENGTH_OF_STAY,
SERVICE_ID,
NATIVE_SERVICE_ID,
FACILITY_ID,
NATIVE_FACILITY_ID,
DISPOSITION_ID,
NATIVE_DISPOSITION_ID,
BIRTH_DATE,
IN_AGE,
AGE_DAYS,
INSURANCE_ID,
NATIVE_INSURANCE_ID,
IPA_ID,
NATIVE_IPA_ID,
ADMIT_ATTEND_ID,
NATIVE_ADMIT_ATTEND_ID,
ADMIT_HOUSE_STAFF_ID,
NATIVE_ADMIT_HOUSE_STAFF_ID,
DISCHARGE_ATTEND_ID,
NATIVE_DISCHARGE_ATTEND_ID,
DISCHARGE_HOUSE_STAFF_ID,
NATIVE_DISCHARGE_HOUSE_STAFF_ID,
ADMIT_SOURCE_ID,
NATIVE_ADMIT_SOURCE_ID,
SOURCE_DATE,
REFERRAL_AGENCY_ID,
NATIVE_REFERRAL_AGENCY_ID,
DISCHARGE_REFERRAL_AGENCY_ID,
NATIVE_DISCHARGE_REFERRAL_AGENCY_ID,
ICD9DX_DISPLAY,
MD5(RTRIM(PATIENT_ID || '~' || MRN || '~' || NATIVE_ACCOUNT_NUMBER_ID || '~' || ADMITTED || '~' || DISCHARGED || '~' || LENGTH_OF_STAY || '~' || NATIVE_SERVICE_ID || '~' || FACILITY_ID || '~' || NATIVE_FACILITY_ID || '~' || NATIVE_DISPOSITION_ID || '~' || IN_AGE || '~' || AGE_DAYS || '~' || NATIVE_INSURANCE_ID || '~' || NATIVE_ADMIT_ATTEND_ID || '~' || DISCHARGE_ATTEND_ID || '~' || NATIVE_DISCHARGE_ATTEND_ID || '~' || DISCHARGE_HOUSE_STAFF_ID || '~' || NATIVE_ADMIT_SOURCE_ID || '~' || NATIVE_REFERRAL_AGENCY_ID || '~' || NATIVE_PAYOR_ID || '~' || NATIVE_ACCOUNT_CLASS_ID || '~' || NATIVE_ADMIT_FACILITY_ID || '~' || ADMIT_NURSING_STATION_ID || '~' || NATIVE_ADMIT_NURSING_STATION_ID || '~' || NATIVE_DISCHARGE_NURSING_STATION_ID || '~' || NATIVE_INSURANCE_COVERAGE_ID || '~' || NATIVE_ADMIT_SERVICE_ID || '~' || NATIVE_INPATIENT_ENCOUNTER_TYPE_ID || '~' || NURSING_STATION_ID,'~'))  AS UPDATE_KEY, -- we can skip SCD - type1
PAYOR_ID,
NATIVE_PAYOR_ID,
ACCOUNT_CLASS_ID,
NATIVE_ACCOUNT_CLASS_ID,
ADMIT_FACILITY_ID,
NATIVE_ADMIT_FACILITY_ID,
ADMIT_NURSING_STATION_ID,
NATIVE_ADMIT_NURSING_STATION_ID,
DISCHARGE_NURSING_STATION_ID,
NATIVE_DISCHARGE_NURSING_STATION_ID,
--OPERATION_TYPE, -- skip this as well
--OPERATION_TIMESTAMP, -- skip this column
INSURANCE_COVERAGE_ID_SK,
NATIVE_INSURANCE_COVERAGE_ID,
'EPIC' AS DATA_SOURCE_NAME,
    LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

from final_query

{% if is_incremental() %}
    WHERE final_query.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_AMBSURG_ENCOUNTER.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}