--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    alias='FACT_ER_HIV',
    unique_key=[],
     pre_hook=[
        "{{ get_materialization() }}",
        "{{ update_pre_data_load_task_run_stats(
            source('helix_analytics_de_proj_cdw', 'FACT_ER_ENCOUNTER'),
            this,
            var('batch_name'),
            model.original_file_path,
            var('where_clause_source_col_name')
        ) }}","{{ set_query_tagging() }}",
        "DELETE FROM {{ source('helix_analytics_de_proj_cdw', 'FACT_ER_HIV') }} feh WHERE EXISTS (SELECT * FROM {{ source('helix_analytics_de_proj_cdw', 'FACT_ER_ENCOUNTER') }} fee WHERE fee.triaged BETWEEN TRUNC(DATEADD(MONTH, -1, CURRENT_DATE)) AND TRUNC(CURRENT_DATE + 1) - INTERVAL '1 SECOND')"
    ],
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


with NEWCONSENT as (
SELECT
ff.NATIVE_FINDING,ff.ACCT_NUM_ID,ff.FINDING_DATETIME
FROM {{ source('helix_analytics_de_proj_cdw', 'FACT_FINDING') }} ff,
(SELECT ACCT_NUM_ID, max(FINDING_ID) as FINDING_ID
FROM {{ source('helix_analytics_de_proj_cdw', 'FACT_FINDING') }} f WHERE f.FINDING_TYPE_ID IN (4812)
AND f.PATIENT_ENCOUNTER_CSN_ID IS NOT null
GROUP BY ACCT_NUM_ID)lastconsent
WHERE lastconsent.FINDING_ID=ff.FINDING_ID),



LOOKUPHIVORDER as (
SELECT "NATIVE_CPOE_TYPE_ID","CPOE_TYPE_DESCRIPTION","CPOE_TYPE_ABBREVIATION","ORDER_TYPE","ORDER_SUB_TYPE","CPT4_CODE","ICD9_CODE" FROM {{ source('helix_analytics_de_proj_cdw','DIM_CPOE_TYPE') }}
WHERE NATIVE_CPOE_TYPE_ID IN (55993,57824,36887,37474,58418,57811,45050,45049)
),


DEPARTMENTS as (
SELECT DEPARTMENT_ID_SK,DEPARTMENT_CODE, DEPARTMENT_DESCRIPTION,3 as NATIVE_ADT_UNIT_TYPE_ID,'Emergency' as orgin FROM {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT') }}
WHERE DATA_SOURCE_NAME ='SOFT' AND POSITION(NATIVE_DEPARTMENT_ID,'-')>0 AND substr(NATIVE_DEPARTMENT_ID,-2) IN ('SE','FE','WE')
UNION
SELECT DEPARTMENT_ID_SK,DEPARTMENT_CODE, DEPARTMENT_DESCRIPTION,3 as NATIVE_ADT_UNIT_TYPE_ID,'Emergency' as orgin FROM {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT') }} WHERE DEPARTMENT_ID_SK IN (28,279,280,5523,5529,5183)
UNION
SELECT DEPARTMENT_ID_SK,DEPARTMENT_CODE, DEPARTMENT_DESCRIPTION,4 as NATIVE_ADT_UNIT_TYPE_ID,'Inpatient' as orgin FROM {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT') }}
WHERE DATA_SOURCE_NAME ='SOFT' AND POSITION(NATIVE_DEPARTMENT_ID,'-')>0 AND substr(NATIVE_DEPARTMENT_ID,-2) IN ('SI','FI','WI') 
UNION
SELECT DEPARTMENT_ID_SK,DEPARTMENT_CODE, DEPARTMENT_DESCRIPTION,4 as NATIVE_ADT_UNIT_TYPE_ID ,'Inpatient' as orgin  FROM {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT') }}
WHERE B_NURSING_STATION=1),

HIVERORDERSPLACED as (
SELECT 
DISTINCT V.ER_VISIT_ID_SK, 1 AS OrderPlaced
FROM 
{{ source('helix_analytics_de_proj_cdw','FACT_NON_MEDICATION_ORDER') }} o 
INNER JOIN LOOKUPHIVORDER ho ON ho.NATIVE_CPOE_TYPE_ID=o.NON_MED_ORDER_TYPE_ID
INNER JOIN {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} v ON v.NATIVE_ACCOUNT_NUMBER_ID=o.NATIVE_ACCOUNT_NUMBER_ID
INNER JOIN DEPARTMENTS d ON d.DEPARTMENT_ID_SK=o.DEPARTMENT_ID 
WHERE
o.ORDER_CREATE_DATETIME>'13 Oct 2015'
AND d.NATIVE_ADT_UNIT_TYPE_ID=3),

HIVKNOWNLABS12 as (
SELECT
e.ER_VISIT_ID_SK,max(l.LAB_TEST_date)LatestLab,1 AS KnownStatus12
FROM 
{{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} e inner JOIN
{{ source('helix_analytics_de_proj_cdw','FACT_HIV_LABORATORY_RESULT') }} l ON l.PATIENT_ID=e.PATIENT_ID 
WHERE
months_between(e.triaged,l.LAB_TEST_DATE)<=12 AND months_between(e.triaged,l.LAB_TEST_DATE)>0
group BY e.ER_VISIT_ID_SK),


HIVKNOWNLABS as (
SELECT
DISTINCT e.ER_VISIT_ID_SK,1 AS KnownStatus,e.PATIENT_ID,e.triaged,l.COLLECTION_DATETIME,l.LAB_ID
FROM 
{{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} e inner JOIN
(
SELECT PATIENT_ID, LAB_TEST_DATE AS Status_date,COLLECTION_DATETIME,LAB_ID FROM {{ source('helix_analytics_de_proj_cdw','FACT_HIV_LABORATORY_RESULT') }}
) l ON l.PATIENT_ID=e.PATIENT_ID 
WHERE
		e.triaged >='01 NOV 2015' AND e.triaged <='02 NOV 2015' and
		 e.facility_id=1 AND 
		l.Status_date < e.triaged),

VICD9DXDIAGNOSIS
AS (
	SELECT '1-' || OPS.NATIVE_OP_VISIT_ID || '-' || OPS.ICD9DX_Pos AS DIAGNOSISID
		,OPV.NATIVE_OP_VISIT_ID AS VisitID
		,1 AS Encounter
		,'OpVisit' AS ENCOUNTER_TYPE
		,OPV.PATIENT_ID
		,OPV.MRN
		,OPV.SEEN AS DIAGNOSIS_Date
		,OPS.ICD9DX_ID
		,OPS.ICD9DX_Code
		,OPS.DIAGNOSIS_TYPE_ID
		,OPS.ICD9DX_Pos
	FROM {{ source('helix_analytics_de_proj_cdw','FACT_OUTPATIENT_ENCOUNTER') }} OPV
	INNER JOIN {{ source('helix_analytics_de_proj_cdw','FACT_ENCOUNTER_ICD9DX') }}  OPS ON OPV.NATIVE_OP_VISIT_ID = OPS.NATIVE_OP_VISIT_ID
	
	UNION ALL
	
	SELECT '2-' || ERV.ER_VISIT_ID_SK || '-' || ERS.ICD9DX_Pos AS DIAGNOSISID
		,ERV.ER_VISIT_ID_SK AS VisitID
		,2 AS Encounter
		,'ErVisit' AS ENCOUNTER_TYPE
		,ERV.PATIENT_ID
		,ERS.MRN
		,ERV.Triaged AS DIAGNOSIS_Date
		,ERS.ICD9DX_ID
		,ERS.ICD9DX_Code
		,ERS.DIAGNOSIS_TYPE_ID
		,ERS.ICD9DX_Pos
	FROM {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} ERV
	INNER JOIN {{ source('helix_analytics_de_proj_cdw','FACT_ENCOUNTER_ICD9DX') }} ERS ON ERV.ER_VISIT_ID_SK = ERS.NATIVE_OP_VISIT_ID
	
	UNION ALL
	
	SELECT '3-' || IPS.NATIVE_INPATIENT_ID || '-' || IPS.ICD9DX_Pos AS DIAGNOSISID
		,IPS.NATIVE_INPATIENT_ID AS VisitID
		,3 AS Encounter
		,'Inpatient' AS ENCOUNTER_TYPE
		,IP.PATIENT_ID
		,IP.MOTHER_MRN
		,IP.Discharged AS DIAGNOSIS_Date
		,IPS.ICD9DX_ID
		,IPS.ICD9DX_Code
		,IPS.DIAGNOSIS_TYPE_ID
		,IPS.ICD9DX_Pos
	FROM  {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER') }}  IP
	INNER JOIN {{ source('helix_analytics_de_proj_cdw','FACT_ENCOUNTER_ICD9DX') }} IPS ON IP.InPATIENT_ID_SK = IPS.NATIVE_INPATIENT_ID
	
	UNION ALL
	
	SELECT '4-' || AMB.AMBSURG_ID_SK || '-' || AMBS.ICD9DX_Pos AS DIAGNOSISID
		,AMB.AMBSURG_ID_SK AS VisitID
		,4 AS Encounter
		,'Ambsurg' AS ENCOUNTER_TYPE
		,AMB.PATIENT_ID
		,AMB.MRN
		,AMB.Discharged AS DIAGNOSIS_Date
		,AMBS.ICD9DX_ID
        ,AMBS.ICD9DX_Code
		,AMBS.DIAGNOSIS_TYPE_ID
		,AMBS.ICD9DX_Pos
	FROM {{ source('helix_analytics_de_proj_cdw','FACT_AMBSURG_ENCOUNTER') }} AMB
	INNER JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DIAGNOSIS') }} AMBS ON AMB.AMBSURG_ID_SK = AMBS.AmbSurg_ID
	),

LOOKUPICD10DX_1
AS (
	SELECT ICD10DX_ID
		,ICD10DX_CODE
		,ICD10DX_CODE_DECIMAL
		,ICD10DX_DESCRIPTION
		,DIAGNOSIS_CATEGORY_ID
		,DATA_SOURCE_NAME
		,OPERATION_TIMESTAMP
	FROM {{ source('helix_analytics_de_proj_cdw','DIM_ICD10DX') }}
    
	),


LOOKUPICD9DX_1
AS (
	SELECT ICD9DX_ID
		,ICD9DX_CODE
		,ICD9DX_DESCRIPTION
		,DIAGNOSIS_CATEGORY_ID
	FROM {{ source('helix_analytics_de_proj_cdw','DIM_ICD9_DIAGNOSIS_CODE') }}
    
	),

LOOKUPHIVICD9DX
AS (
	SELECT "ICD9DX_ID"
		,"ICD9DX_CODE"
		,"ICD9DX_DESCRIPTION"
		,"DIAGNOSIS_CATEGORY_ID"
	FROM LOOKUPICD9DX_1
	WHERE ICD9DX_CODE IN (
			'042'
			,'042.0'
			,'042.1'
			,'042.2'
			,'042.9'
			,'043'
			,'043.0'
			,'043.1'
			,'043.2'
			,'043.3'
			,'043.9'
			,'044'
			,'044.0'
			,'044.9'
			,'079.53'
			,'795.78'
			,'V08'
			)
	),



HIVICD9DX AS (
	SELECT Visitid
		,ENCOUNTER_TYPE
		,PATIENT_ID
		,diagnosis_date
		,LookupHIVICD9DX.ICD9DX_CODE
	FROM VICD9DXDIAGNOSIS
	INNER JOIN lookupHIVICD9DX ON lookupHIVICD9DX.ICD9DX_ID = VICD9DXDIAGNOSIS.ICD9DX_ID
	WHERE VICD9DXDIAGNOSIS.encounter IN (3,4)
	),


VICD10DXDIAGNOSIS AS(
SELECT   '1-' || OPS.NATIVE_OP_VISIT_ID || '-' || OPS.ICD10DX_Pos  AS DIAGNOSISID,
          OPV.NATIVE_OP_VISIT_ID AS VisitID,
          1 AS Encounter ,
          'OpVisit' as ENCOUNTER_TYPE,
          OPV.PATIENT_ID,
          OPV.MRN,
          OPV.SEEN as DIAGNOSIS_Date,
          OPS.ICD10DX_ID,
          OPS.ICD10DX_Code,
          OPS.DIAGNOSIS_TYPE_ID,
          OPS.ICD10DX_Pos
  FROM    {{ source('helix_analytics_de_proj_cdw','FACT_OUTPATIENT_ENCOUNTER') }} OPV
  INNER JOIN {{ source('helix_analytics_de_proj_cdw','FACT_ENCOUNTER_ICD10DX') }} OPS
          ON OPV.NATIVE_OP_VISIT_ID = OPS.NATIVE_OP_VISIT_ID
          WHERE OPS.ETL_DELETE_FLG='N'
UNION ALL
  SELECT  '2-' || ERS.NATIVE_ER_VISIT_ID || '-' || ERS.ICD10DX_Pos  AS DIAGNOSISID,
          ERS.NATIVE_ER_VISIT_ID AS VisitID,
          2 AS Encounter,
          'ErVisit' as ENCOUNTER_TYPE,
          ERV.PATIENT_ID,
          ERV.NATIVE_MRN,
          ERV.Triaged as DIAGNOSIS_Date,
          ERS.ICD10DX_ID,
          ERS.ICD10DX_Code,
          ERS.DIAGNOSIS_TYPE_ID,
          ERS.ICD10DX_Pos
  FROM    {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }}  ERV
  INNER JOIN  {{ source('helix_analytics_de_proj_cdw','FACT_ENCOUNTER_ICD10DX') }}  ERS
          ON ERV.ER_VISIT_ID_SK = ERS.NATIVE_ER_VISIT_ID
          WHERE ERS.ETL_DELETE_FLG='N'
UNION ALL
  SELECT  '3-' || IPS.NATIVE_INPATIENT_ID || '-' || IPS.ICD10DX_Pos  AS DIAGNOSISID,
          IPS.NATIVE_INPATIENT_ID AS VisitID,
          3 AS Encounter,
          'Inpatient' as ENCOUNTER_TYPE,
          IP.PATIENT_ID,
          IP.MOTHER_MRN,
          IP.Discharged AS DIAGNOSIS_Date,
          IPS.ICD10DX_ID,
          IPS.ICD10DX_Code,
          IPS.DIAGNOSIS_TYPE_ID,
          IPS.ICD10DX_Pos
  FROM   {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER') }} IP
  INNER JOIN  {{ source('helix_analytics_de_proj_cdw','FACT_ENCOUNTER_ICD10DX') }}  IPS
          ON IP.InPATIENT_ID_SK = IPS.NATIVE_INPATIENT_ID
          WHERE IPS.ETL_DELETE_FLG='N'
  UNION ALL
  SELECT  '4-' || AMBS.NATIVE_AMBSURG_ID || '-' || AMBS.ICD10DX_Pos AS DIAGNOSISID,
          AMBS.NATIVE_AMBSURG_ID AS VisitID,
          4 AS Encounter,
          'Ambsurg' as ENCOUNTER_TYPE,
          AMB.PATIENT_ID,
          AMB.MRN,
          AMB.Discharged as DIAGNOSIS_Date,
          AMBS.ICD10DX_ID,
          AMBS.ICD10DX_Code,
          AMBS.DIAGNOSIS_TYPE_ID,
          AMBS.ICD10DX_Pos
  FROM   {{ source('helix_analytics_de_proj_cdw','FACT_AMBSURG_ENCOUNTER') }} AMB
INNER JOIN  {{ source('helix_analytics_de_proj_cdw','FACT_ENCOUNTER_ICD10DX') }}  AMBS
 ON AMB.AMBSURG_ID_SK = AMBS.NATIVE_AMBSURG_ID
WHERE AMBS.ETL_DELETE_FLG='N'),



LOOKUPHIVICD10DX AS (
SELECT "ICD10DX_ID","ICD10DX_CODE","ICD10DX_CODE_DECIMAL","ICD10DX_DESCRIPTION","DIAGNOSIS_CATEGORY_ID","DATA_SOURCE_NAME","OPERATION_TIMESTAMP" FROM  {{ source('helix_analytics_de_proj_cdw','DIM_ICD10DX') }}
WHERE ICD10DX_CODE_DECIMAL IN 
('B20','O98.719','O98.711','O98.712','O98.713','B97.35','Z21')),


HIVICD10DX
AS (
	SELECT Visitid
		,ENCOUNTER_TYPE
		,PATIENT_ID
		,diagnosis_date
		,LookupHIVICD10DX.ICD10DX_CODE
	FROM VICD10DXDIAGNOSIS
	INNER JOIN lookupHIVICD10DX ON lookupHIVICD10DX.ICD10DX_ID = VICD10DXDIAGNOSIS.ICD10DX_ID
	WHERE VICD10DXDIAGNOSIS.encounter = 3
	),

 HIVKPOSITIVESTATUS as (
SELECT
PATIENT_ID,min(Statusdate)Earliest_Positive_Date,1 AS HIVPosStatus
FROM 
(
SELECT PATIENT_ID, LAB_TEST_DATE AS Statusdate FROM {{ source('helix_analytics_de_proj_cdw','FACT_HIV_LABORATORY_RESULT') }} WHERE POS_FLAG=1
UNION
SELECT PATIENT_ID, PROBLEM_CREATE_DATE AS Statusdate FROM   {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT_DIAGNOSIS') }}
UNION 
SELECT PATIENT_ID, diagnosis_date FROM HIVICD9DX
UNION
SELECT PATIENT_ID, diagnosis_date FROM HIVICD10DX
) ListOfPositvePatients
GROUP BY PATIENT_ID),


HIVICD10DX as(
SELECT 
Visitid,ENCOUNTER_TYPE,PATIENT_ID,diagnosis_date,LookupHIVICD10DX.ICD10DX_CODE
FROM VICD10DXDIAGNOSIS INNER JOIN lookupHIVICD10DX ON lookupHIVICD10DX.ICD10DX_ID=VICD10DXDIAGNOSIS.ICD10DX_ID
WHERE
VICD10DXDIAGNOSIS.encounter=3)


 
 SELECT
    to_number(v.triaged_date_key) as ERFACTDATEKEY,
    v.Triaged as TRIAGEDATEANDTIME,
    V.ER_VISIT_ID_SK as er_visit_id,
    v.Facility_ID as FACILITY_ID,
    v.PATIENT_ID as PATIENT_ID,
    v.INSURANCE_ID AS INSURANCEID,
    v.Charge_location_ID AS CHARGELOCATIONID,
    p.EARLIEST_POSITIVE_DATE AS EARLIESTPOSITIVEDATETIME,
    to_number(CAST(EXTRACT(YEAR FROM P.EARLIEST_POSITIVE_DATE) AS VARCHAR2(4)) ||
            CASE WHEN EXTRACT(MONTH FROM P.EARLIEST_POSITIVE_DATE) < 10 THEN '0'|| CAST(EXTRACT(MONTH FROM P.EARLIEST_POSITIVE_DATE) AS VARCHAR2(2))
            ELSE CAST(EXTRACT(MONTH FROM P.EARLIEST_POSITIVE_DATE) AS VARCHAR2(2)) END||
            CASE WHEN EXTRACT(DAY FROM P.EARLIEST_POSITIVE_DATE) < 10 THEN '0'|| CAST(EXTRACT(DAY FROM P.EARLIEST_POSITIVE_DATE) AS VARCHAR2(2))
            ELSE CAST(EXTRACT(DAY FROM P.EARLIEST_POSITIVE_DATE) AS VARCHAR2(2)) END) AS EARLIESTPOSITIVEDATEKEY,
    CASE WHEN v.AGE BETWEEN 21 AND 64 THEN 1 ELSE 0 END AS Age21to64Flag,
    CASE WHEN v.AGE BETWEEN 13 AND 64 THEN 1 ELSE 0 END AS Age13to64,
    CASE WHEN p.HIVPOSSTATUS IS NULL THEN 0 ELSE 1 END AS HIVPosStatus,
    CASE WHEN l.er_visit_id IS NULL THEN 0 ELSE 1 END AS TestPerformed,
    CASE WHEN p.HIVPOSSTATUS IS NOT NULL OR kl.KNOWNSTATUS=1 THEN 1 ELSE 0 END AS HIVKnownStatus,
    CASE WHEN p.HIVPOSSTATUS IS NOT NULL OR k12.KNOWNSTATUS12=1 THEN 1 ELSE 0 END AS HIVKnownStatus12
    ,CASE WHEN o.ORDERPLACED IS NULL THEN 0 ELSE 1 END AS orderplaced
    ,CASE
    WHEN v.DISCHARGED IS NULL AND i.er_visit_id IS NULL THEN 0
    WHEN i.er_visit_id IS NOT NULL AND i.DISCHARGED IS NULL THEN 0
    ELSE 1
    END AS HouseStatus
    ,CURRENT_DATE()
    ,CASE
    WHEN v.CHARGE_LOCATION_ID IN(280,1823) AND v.FACILITY_ID=1 THEN 'CHAM ER'
    ELSE
    f.FACILITY_DESCRIPTION||' '||'ER'
    END AS EDLOcation,
    CAST (v.ACCT_NUM_ID AS NUMBER) AS Accountnumber,
    CASE
    WHEN l.er_visit_id IS NOT NULL AND p.HIVPOSSTATUS IS NULL AND newpos.er_visit_id IS NOT null THEN 1 ELSE 0 END AS NewHIVInED,
    NULL AS CONSENTDATE, ----c.LGHE_IDATETIME AS CONSENTDATE, 
    NULL AS CONSENTUSER,--c.DISPLAY_NM AS CONSENTUSER, 
    NULL AS CONSENTSTATUS,---c.LGHE_STATUS AS CONSENTSTATUS
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    FROM 
   {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} v
    LEFT JOIN (SELECT DISTINCT er_visit_id FROM {{ source('helix_analytics_de_proj_cdw','FACT_HIV_LABORATORY_RESULT') }} HIVLABS, {{ source('helix_analytics_de_proj_cdw','DIM_HIV_LAB_TEST') }}  t 
    WHERE t.LAB_TEST_ID=HIVLABS.LAB_TEST_ID AND t.TEST_TYPE='Diagnostic'AND NORMALIZED_RESULT IS NOT NULL AND er_visit_id IS NOT null) l ON l.er_visit_id=V.ER_VISIT_ID_SK
    LEFT JOIN HIVKPOSITIVESTATUS p ON p.PATIENT_ID=v.PATIENT_ID AND P.EARLIEST_POSITIVE_DATE<=v.triaged
    LEFT JOIN HIVKNOWNLABS kl ON kl.ER_VISIT_ID_SK=V.ER_VISIT_ID_SK
    LEFT JOIN HIVKNOWNLABS12 k12 ON k12.ER_VISIT_ID_SK=V.ER_VISIT_ID_SK
    LEFT JOIN HIVERORDERSPLACED o ON o.ER_VISIT_ID_SK=V.ER_VISIT_ID_SK
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER') }} i ON V.ER_VISIT_ID_SK=i.er_visit_id
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_FACILITY') }} f ON f.FACILITY_ID_SK=v.FACILITY_ID
    LEFT JOIN
    (SELECT DISTINCT er_visit_id 
    FROM 
    {{ source('helix_analytics_de_proj_cdw','FACT_HIV_LABORATORY_RESULT') }} HL,{{ source('helix_analytics_de_proj_cdw','DIM_HIV_LAB_TEST') }}  t 
    WHERE 
    t.LAB_TEST_ID=HL.LAB_TEST_ID 
    AND t.TEST_TYPE='Diagnostic' AND HL.NORMALIZED_RESULT='Positive (Confirmed)') NewPos
    ON NewPos.er_visit_id=V.ER_VISIT_ID_SK
    LEFT JOIN 
    (----SELECT LGHE_ACCT, LGHE_IDATETIME,DISPLAY_NM,LGHE_STATUS FROM HIV.HIVLASTLGHE
    ----UNION
    SELECT CAST (NewConsent.ACCT_NUM_ID AS NUMBER) AS ACCT_NUM_ID,FINDING_DATETIME,NULL,CASE 
    WHEN NewConsent.NATIVE_FINDING='No, patient declined testing' THEN 'N'
    WHEN NewConsent.NATIVE_FINDING='Yes, patient would like to be tested' THEN 'Y'
    ELSE
    'U'
    END  
    FROM NEWCONSENT) c 
    ON c.ACCT_NUM_ID = CAST(v.ACCT_NUM_ID AS NUMBER)
    WHERE v.triaged BETWEEN DATEADD(month, -1, CURRENT_DATE()) AND DATEADD(second, -1, DATEADD(day, 1, CURRENT_DATE()))


{% if is_incremental() %}
 WHERE LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}


