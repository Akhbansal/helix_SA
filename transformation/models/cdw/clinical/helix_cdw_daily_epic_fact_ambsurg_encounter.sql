-- Model to load incremental data into FACT_AMBSURG_ENCOUNTER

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
		enc1.PAT_ENC_CSN_ID,
        pat.PAT_MRN_ID,
        enc1.PAT_ID,
        enc1.HSP_ACCOUNT_ID,
        enc1.HOSP_ADMSN_TIME,	
        enc1.HOSP_DISCH_TIME,
        enc1.HOSP_SERV_C,
        enc1.HOSPITAL_AREA_ID,
        enc1.DISCH_DISP_C,
        pat.BIRTH_DATE,
        acct.PRIMARY_PLAN_ID,
        acct.PRIMARY_PAYOR_ID,
        enc1.ADMISSION_PROV_ID,
        enc1.ADMIT_SOURCE_C,
        enc1.DISCHARGE_PROV_ID,
        adt_disch.DEPARTMENT_ID AS DISCH_DEPARTMENT_ID,
        adt_adm.PAT_SERVICE_C,
        adt_adm.DEPARTMENT_ID AS ADM_DEPARTMENT_ID,
        enc1.ADT_PAT_CLASS_C,
        acct.ACCT_CLASS_HA_C,
        adt_adm_dep.PARENT_HOSP_ID,
        h2.ADM_SRC_POS_ID,
        h2.DIS_DEST_POS_ID,
        enc1.CONTACT_DATE,
        acct.COVERAGE_ID,
        enc1.LAST_MODIFIED_DATE
	FROM {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc1 
	left JOIN {{ source('helix_analytics_de_proj_raw_bkp','RAW_IP_DATA_STORE') }} ids 
        ON ids.EPT_CSN = enc1.PAT_ENC_CSN_ID
	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_OR_LOG') }} ol 
        ON ol.INPATIENT_DATA_ID = ids.INPATIENT_DATA_ID AND ol.PAT_TYPE_C = 106
	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_EPI_STATUS') }} es 
        ON es.EPI_STATUS_C = ids.RECORD_STATUS_C
	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_OR_STATUS') }} os 
        ON os.STATUS_C = ol.STATUS_C
	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP_2') }} h2 
        ON h2.PAT_ENC_CSN_ID = enc1.PAT_ENC_CSN_ID
	INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat 
        ON enc1.PAT_ID = pat.PAT_ID
	INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} acct 
        ON enc1.HSP_ACCOUNT_ID = acct.HSP_ACCOUNT_ID
	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt_disch 
        ON enc1.DIS_EVENT_ID = adt_disch.EVENT_ID
	    AND adt_disch.DELETE_TIME IS NULL
	INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt_adm 
        ON adt_adm.EVENT_ID = enc1.OP_ADM_EVENT_ID
	    AND adt_adm.DELETE_TIME IS NULL
	    AND adt_adm.PAT_CLASS_C = 106
	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_DEP_3') }} adt_adm_dep 
        ON adt_adm_dep.DEPARTMENT_ID = adt_adm.DEPARTMENT_ID
	LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_DISCH_DISP') }} dd 
        ON dd.DISCH_DISP_C = enc1.DISCH_DISP_C
	WHERE  
        (ol.PAT_TYPE_C = 106 OR enc1.HOSP_SERV_C IS NOT NULL )
	    AND (
	      enc1.HOSP_DISCH_TIME IS NULL
	      OR enc1.HOSP_DISCH_TIME >= to_date('01/30/2016 00:00:00', 'mm/dd/yyyy hh24:mi:ss')
	    )
	    AND (pat.PAT_MRN_ID is not null and enc1.HSP_ACCOUNT_ID is not null and enc1.PAT_ID is not null)
),

final_query AS (
	SELECT DISTINCT 
		(TO_NUMBER(BQ.PAT_ENC_CSN_ID) + 100000000000) as AMBSURG_ID_SK,
		TO_CHAR(TO_NUMBER(BQ.PAT_ENC_CSN_ID)) AS NATIVE_AMBSURG_ID,
		BQ.PAT_ID as PATIENT_ID,
		BQ.PAT_MRN_ID as MRN,
		TO_CHAR(TO_NUMBER(BQ.HSP_ACCOUNT_ID)) AS NATIVE_ACCOUNT_NUMBER_ID,
		BQ.HOSP_ADMSN_TIME AS ADMITTED,
		BQ.HOSP_DISCH_TIME AS DISCHARGED,
        CASE 
          WHEN BQ.HOSP_DISCH_TIME IS NULL 
            THEN DATEDIFF(day, BQ.HOSP_ADMSN_TIME, current_date())
          ELSE DATEDIFF(day, BQ.HOSP_ADMSN_TIME, BQ.HOSP_DISCH_TIME)
        END AS LENGTH_OF_STAY,
        BQ.BIRTH_DATE,
        DATEDIFF(year, BQ.BIRTH_DATE, BQ.HOSP_ADMSN_TIME) AS AGE,
        DATEDIFF(day, BQ.BIRTH_DATE, BQ.HOSP_ADMSN_TIME) AS AGE_DAYS,
        COVERAGE.INSURANCE_COVERAGE_ID_SK AS INSURANCE_COVERAGE_ID,
		COVERAGE.NATIVE_COVERAGE_ID AS NATIVE_INSURANCE_COVERAGE_ID,
		BQ.LAST_MODIFIED_DATE
 	FROM BASE_QUERY BQ
	LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_INSURANCE_COVERAGE') }} COVERAGE
		ON COVERAGE.NATIVE_COVERAGE_ID = TO_CHAR(TO_NUMBER(BQ.COVERAGE_ID))
)

SELECT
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
    AGE,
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
    UPDATE_KEY,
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
    INSURANCE_COVERAGE_ID,
    NATIVE_INSURANCE_COVERAGE_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'), var('job_name')) }},
    ENCOUNTER_ID,
    CREATE_JOB_ID,
    UPDATE_JOB_ID,
    CREATED_TIMESTAMP,
    MODIFIED_BY,
    MODIFIED_TIMESTAMP
FROM final_query


{% if is_incremental() %}
  WHERE COALESCE(final_query.LAST_MODIFIED_DATE, TO_TIMESTAMP('1900-01-01'))
      >= (SELECT COALESCE(MAX(LAST_MODIFIED_DATE), TO_TIMESTAMP('1900-01-01')) 
          FROM {{ this }})
  OR NOT EXISTS (
        SELECT 1
        FROM {{ this }} t
        WHERE TRIM(t.NATIVE_AMBSURG_ID) = TRIM(final_query.NATIVE_AMBSURG_ID)
  )
{% endif %}
