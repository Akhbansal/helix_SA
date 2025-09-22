
--Model to load incremental data from FACT_TRANSFER_FORM_DATA

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_TRANSFER_FORM_DATA',
    unique_key='INPATIENT_ID',
  	pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC_HSP_TRANSFER'),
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
    )}}"," DELETE FROM {{ this }} A
WHERE TRANSFER_FORM_DATA_ID IN (
    SELECT TRANSFER_FORM_DATA_ID
    FROM {{ this }} A
    JOIN {{ source('helix_analytics_de_proj_cdw', 'FACT_INPATIENT_ENCOUNTER') }} B
    ON A.NATIVE_ACCOUNT_NUMBER_ID = B.NATIVE_ACCOUNT_NUMBER_ID
    AND A.ADMIT_TED::DATE >= TO_DATE('{{ var('fact_transfer_form_data')['TGT_ADMITTED'] }}', 'DD-MON-YY')
    AND B.NATIVE_INPATIENT_ID NOT IN (
        SELECT PAT_ENC_CSN_ID
        FROM {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC_HSP_TRANSFER') }}
    )
) "
    ]
)}}


with CTE as (SELECT
    ref.pos_name,
    a.NATIVE_INPATIENT_ID as inpatientid,
    a.NATIVE_ACCOUNT_NUMBER_ID as nativeacctnumid,
    a.admitted,
       CASE
        WHEN a.ADMIT_FACILITY_ID IN  {{ var('fact_transfer_form_data')['ADMITFACILITYID'] }}  THEN a.ADMIT_FACILITY_ID
        ELSE 3
    END admitfacilityid,
    a.ADMIT_SERVICE_ID as admitserviceid,
   '0' as binactive,
     CASE
        WHEN a.ADMIT_FACILITY_ID = 1 THEN 'Moses'
        WHEN a.ADMIT_FACILITY_ID = 1 THEN 'Eistein'
        WHEN a.ADMIT_FACILITY_ID = 1 THEN 'Wakefield'
        ELSE 'Other'
    END ADMITCAMPUS,
    b.date_key          admitteddatekey,
    c.mrn,
    c.FIRST_NAME as      patientfirstname,
    c.LAST_NAME       patientlastname,
    xd.service_DESCRIPTION as   admitservice,
    xe.PROVIDER_DESCRIPTION as providerdesc,
    case WHEN ( ref.pos_name LIKE '%SOUND%' OR upper(ref.pos_name) LIKE '%ROCHELLE%' ) THEN 'Montefiore New Rochelle'
       WHEN upper(ref.pos_name) LIKE '%JOHN%DOBBS%FERRY%' THEN 'Saint John''s Riverside Hospital - Dobbs Ferry Pavilion(NY)'       
       WHEN upper(ref.pos_name) LIKE 'PAVILION%IP%' THEN 'Saint John''s Riverside Hospital - Andrus Pavilion(NY)'
       WHEN upper(ref.pos_name) LIKE '%JOHN%' THEN 'Saint John''s Riverside Hospital - Andrus Pavilion(NY)'
       WHEN upper(ref.pos_name) LIKE '%JOSEPH%' THEN 'Saint Joseph''s Hospital(NY)'
       WHEN upper(ref.pos_name) LIKE '%VERNON%' THEN 'Montefiore Mount Vernon'
       WHEN upper(ref.pos_name) LIKE '%NYACK%' THEN 'Nyack Hospital'        
       WHEN upper(ref.pos_name) LIKE '%LUKE%NEWBURGH' THEN 'Saint Luke''s Cornwall Hospital - Newburgh Campus' 
       WHEN upper(ref.pos_name) LIKE '%LUKE%' THEN 'Saint Luke''s Cornwall Hospital - Cornwall Campus'
       WHEN upper(ref.pos_name) LIKE '%WHITE%' THEN 'White Plains Hospital'
       WHEN upper(ref.pos_name) LIKE '%WP%' THEN 'White Plains Hospital'
       WHEN a.ADMIT_FACILITY_ID =  {{ var('fact_transfer_form_data')['WHEN_ADMITFACILITYID'] }}  THEN 'Montefiore Westchester Square'
       WHEN ref.pos_name IS NOT NULL THEN ref.pos_name 
       WHEN substr(xf.FACILITY_ABBREVIATION, 1, 2) LIKE 'CH' THEN 'CHAM'
       ELSE xf.FACILITY_ABBREVIATION
    END AS REFERRINGHOSP,
c.DATE_OF_BIRTH as DOB,ref.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
FROM
 {{ ref('helix_stg_daily_epic_stg_clarity_pat_enc_hsp_transfer') }} ref
 JOIN  {{ source('helix_analytics_de_proj_cdw', 'FACT_INPATIENT_ENCOUNTER') }} a on pat_enc_csn_id = NATIVE_INPATIENT_ID 
 JOIN  {{ source('helix_analytics_de_proj_cdw', 'DIM_DATE') }} b ON a.admitted::date = actual_date
 JOIN  {{ source('helix_analytics_de_proj_cdw', 'DIM_PATIENT') }} c ON a.PATIENT_ID = c.Patient_Id_SK
 LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_PROVIDER') }} xe ON a.NATIVE_ADMIT_ATTEND_ID = xe.NATIVE_PROVIDER_ID
 LEFT JOIN  {{ source('helix_analytics_de_proj_cdw', 'DIM_SERVICE') }}  xd ON a.NATIVE_ADMIT_SERVICE_ID = xd.NATIVE_service_ID
 LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_FACILITY') }} xf ON a.NATIVE_ADMIT_FACILITY_ID = xf.NATIVE_Facility_ID)
     
SELECT 
	 COALESCE(
            (SELECT MAX(TRANSFER_FORM_DATA_ID)
            FROM {{ source('helix_analytics_de_proj_cdw','FACT_TRANSFER_FORM_DATA')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY inpatientid) AS TRANSFER_FORM_DATA_ID,

    SYSTIMESTAMP() AS TRANSFER_CALL_DATE,
    CTE.admitted AS ADMIT_TED,
    CTE.patientfirstname AS PATIENT_FIRST_NAME,
    CTE.patientlastname AS PATIENT_LAST_NAME,
    CTE.MRN AS MRN,
    CTE.inpatientid AS INPATIENT_ID,
    CTE.nativeacctnumid AS NATIVE_ACCOUNT_NUMBER_ID,
    CTE.DOB AS DATE_OF_BIRTH,
    CTE.REFERRINGHOSP AS REFER_HOSPITAL,
    NULL AS REFER_PROVIDER_FIRST_NAME,
    NULL AS REFER_PROVIDER_LAST_NAME,
    CTE.ADMITCAMPUS AS ADMIT_CAMPUS,
    CTE.admitfacilityid AS ADMIT_FACILITY_ID,
    CTE.admitservice AS ADMIT_SERVICE,
    CTE.admitserviceid AS ADMIT_SERVICE_ID,
    CTE.providerdesc AS ADMIT_PROVIDER_FIRST_NAME,
    NULL AS ADMIT_PROVIDER_LAST_NAME,
    'EPIC' AS DATA_SOURCE_NAME,
	LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM CTE
    
{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_TRANSFER_FORM_DATA.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
