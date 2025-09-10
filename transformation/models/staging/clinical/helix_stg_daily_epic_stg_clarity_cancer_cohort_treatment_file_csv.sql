
--Model to load incremental data from STG_CLARITY_CANCER_COHORT_TREATMENT_FILE_CSV

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CANCER_COHORT_TREATMENT_FILE_CSV',
    unique_key='mrn',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw', 'FACT_PATIENT_CANCER_COHORT'),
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



WITH Cohorts AS (
    SELECT 
        PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_KEY, 
        PT.MRN , 
        1 AS CANCER_TRTMNT_TYPE_KEY,
        FACT1.CASE_NAME, 
        FACT1.DAY_ZERO_DATE AS SERVICE_DATE,
        CIT.CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION AS TEAM_OR_OR_PROV_SERV, 
        NULL AS TUMOR_SITE_OR_OR_PROC_BUCKET,
        FACT1.FIRST_TREATMENT_DATE as FIRST_TRTMNT_DATE, 
        FACT1.LAST_TREATMENT_DATE as LAST_TRTMNT_DATE, 
        FACT1.END_DATE, 
        -- PT.DODINHOUSE, TODO TO BE UPDATED 
        NULL as DODINHOUSE,
        FACT1.ACTIVE_CANCER_FLAG,
        FACT1.FIRST_TREATMENT_TYPE_ID as FIRST_TRTMNT_TYPE_KEY,
        FACT1.LAST_TREATMENT_TYPE_ID as LAST_TRTMNT_TYPE_KEY,
        FACT1.OVERLAPPING_CANCER_FLAG as OVRLPPNG_CANCER_FLAG
    FROM 
        {{ source("helix_analytics_de_proj_cdw", "FACT_PATIENT_CANCER_COHORT") }} FACT1
        
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PATIENT") }} PT 
        ON FACT1.PATIENT_ID=PT.PATIENT_ID_SK

        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_CANCER_INTERDISCIPLINARY_TEAM") }} CIT 
        ON FACT1.CANCER_INTERDISCIPLINARY_TEAM_ID=CIT.CANCER_INTERDISCIPLINARY_TEAM_ID_SK
),
Treatments as (
    ----SURG
    SELECT 
        DISTINCT NULL AS PAT_CANCER_COHORT_KEY,
        PATIENT_MRN_ID AS MRN, 
        2 as CANCER_TRTMNT_TYPE_KEY, CASE_NAME,
        SURGERY_DATE AS SERVICE_DATE, 
        SURG.OR_PROVIDER_SERVICE as OR_PROV_SERVICE,
        SURG.OR_PROCEDURE_BUCKET as TUMOR_SITE, 
        NULL AS FIRST_TRTMNT_DATE, NULL AS LAST_TRTMNT_DATE, 
        NULL AS END_DATE, 
        NULL AS DODINHOUSE
    FROM 
         {{ source("helix_analytics_de_proj_cdw", "FACT_CANCER_CENTER_PROCEDURE") }}  SURG
    WHERE 
        SURGERY_DATE>=TO_DATE({{ var('fact_patient_cancer_cohort')['Surg_LIVE_DT'] }},'YYYYMMDD') --30 DAYS Prior to +path (started on 9/1/2019), ###need to be dynamic, based on MRN's day0
        AND OR_PROCEDURE_BUCKET='{{ var('fact_patient_cancer_cohort')['OperProc'] }}' -- exclude biopsy
        -- AND EDW_DELETE_FLG='N' TODO TO BE UPDATED 

    UNION

    ----RAD ONC
    SELECT 
        DISTINCT NULL AS PAT_CANCER_COHORT_KEY,
        PATIENT_MRN_ID AS MRN, 
        3 AS CANCER_TRTMNT_TYPE_KEY, 
        NULL,
        CONTACT_DATE,
        INTER_DISCIPLINARY_TEAM as INTERDISCIPLINARY_TEAM, 
        TUMOR_SITE, 
        NULL AS FIRST_TRTMNT_DATE,
        NULL AS LAST_TRTMNT_DATE,
        NULL AS END_DATE,
        NULL AS DODINHOUSE
    FROM 
         {{ source("helix_analytics_de_proj_cdw", "FACT_CANCER_MED_RAD_TREATMENT") }}  RAD
    WHERE 
        CONTACT_DATE>=TO_DATE({{ var('fact_patient_cancer_cohort')['MedRad_LIVE_DT'] }},'YYYYMMDD') -- After +path (started on 9/1/2019)
        AND VISIT_ID <> '{{ var('fact_patient_cancer_cohort')['Rad_VISIT_ID'] }}'-- Added to exclude CT SIM on 3/2/2020
        --AND PAT_MRN_ID=:MRN

    UNION

    ----MED ONC Non-OralChimo
    SELECT
        DISTINCT NULL AS PAT_CANCER_COHORT_KEY, 
        PATIENT_MRN_ID AS MRN, 4 as CANCER_TRTMNT_TYPE_KEY,
        NULL AS CASE_NAME, 
        MED.TAKEN_TIME SERVICE_DATE ,
        INTER_DISCIPLINARY_TEAM as INTERDISCIPLINARY_TEAM,
        TUMOR_SITE ,
        NULL AS FIRST_TRTMNT_DATE, 
        NULL AS LAST_TRTMNT_DATE, 
        NULL AS END_DATE, 
        NULL AS DODINHOUSE
    FROM 
        {{ source("helix_analytics_de_proj_cdw", "FACT_CANCER_MED_ONC_TREATMENT") }}  MED
    WHERE 
        TAKEN_TIME>=TO_DATE({{ var('fact_patient_cancer_cohort')['MedRad_LIVE_DT'] }},'YYYYMMDD') -- After +path (started on 9/1/2019)
        AND TREATMENT_TYPE<>'{{ var('fact_patient_cancer_cohort')['OralChimo'] }}'


    UNION

    ----MED ONC ORAL CHIMO
    SELECT
        DISTINCT NULL AS PAT_CANCER_COHORT_KEY, 
        PATIENT_MRN_ID AS MRN,
        4 as CANCER_TRTMNT_TYPE_KEY,  
        NULL AS CASE_NAME,-- TREATMENT_TYPE, MED.TAKEN_TIME,
        ORDERING_DATE AS SERVICE_DATE ,
        INTER_DISCIPLINARY_TEAM AS INTERDISCIPLINARY_TEAM,
        TUMOR_SITE , 
        NULL AS FIRST_TRTMNT_DATE, 
        NULL AS LAST_TRTMNT_DATE, 
        NULL AS END_DATE,
        NULL AS DODINHOUSE
    FROM 
        {{ source("helix_analytics_de_proj_cdw", "FACT_CANCER_MED_ONC_TREATMENT") }} MED
    WHERE 
        ORDERING_DATE>=TO_DATE({{ var('fact_patient_cancer_cohort')['MedRad_LIVE_DT'] }},'YYYYMMDD') -- After +path (started on 9/1/2019)
        AND TREATMENT_TYPE='{{ var('fact_patient_cancer_cohort')['OralChimo'] }}'
),

PATH_RES_PMR AS (
   ----PATH RESULT
    SELECT 
        PAT_CANCER_COHORT_KEY,
        MRN, 
        CANCER_TRTMNT_TYPE_KEY,
        CASE_NAME,
        SERVICE_DATE, 
        TEAM_OR_OR_PROV_SERV,
        TUMOR_SITE_OR_OR_PROC_BUCKET,
        FIRST_TRTMNT_DATE, 
        LAST_TRTMNT_DATE, END_DATE,
        DODINHOUSE ,
        ACTIVE_CANCER_FLAG,
        FIRST_TRTMNT_TYPE_KEY,
        LAST_TRTMNT_TYPE_KEY,
        NULL as TROW,
        OVRLPPNG_CANCER_FLAG
    FROM
        Cohorts

    UNION

    SELECT
        PAT_CANCER_COHORT_KEY, 
        MRN,
        CANCER_TRTMNT_TYPE_KEY, 
        CASE_NAME,
        SERVICE_DATE, 
        OR_PROV_SERVICE, 
        TUMOR_SITE, 
        FIRST_TRTMNT_DATE, 
        LAST_TRTMNT_DATE, 
        END_DATE,
        DODINHOUSE, 
        NULL AS ACTIVE_CANCER_FLAG ,
        NULL AS FIRST_TRTMNT_TYPE_KEY,
        NULL AS LAST_TRTMNT_TYPE_KEY,
        ROW_NUMBER() OVER ( PARTITION BY T.MRN ORDER BY T.MRN,T.SERVICE_DATE) TROW,
        null as OVRLPPNG_CANCER_FLAG
    FROM
        Treatments T
),

Candidate_Cohort AS (
    SELECT
        MRN,
        MAX(ACTIVE_CANCER_FLAG)
    FROM 
        Cohorts 
    WHERE 
        ACTIVE_CANCER_FLAG='Y' 
    GROUP BY MRN 
)


SELECT distinct 
    PRP.MRN as mrn,
    PRP.PAT_CANCER_COHORT_KEY as cohortId,
    PRP.CANCER_TRTMNT_TYPE_KEY as treatmenType,
    NVL(PRP.CASE_NAME, 'NO_CASE_NAME') as caseName,
    TO_VARCHAR(DATEADD('second',COALESCE(PRP.TROW, 0),PRP.SERVICE_DATE),'YYYY-MM-DD HH24:MI:SS') AS SERVICE_DATE,
    PRP.TEAM_OR_OR_PROV_SERV as service,
    PRP.TUMOR_SITE_OR_OR_PROC_BUCKET as Bucket,
    TO_VARCHAR(PRP.FIRST_TRTMNT_DATE, 'YYYY-MM-DD HH24:MI:SS') as firstTreatDate,
    TO_VARCHAR(PRP.LAST_TRTMNT_DATE, 'YYYY-MM-DD HH24:MI:SS')as lastTreatDate,
    TO_VARCHAR(PRP.END_DATE, 'YYYY-MM-DD HH24:MI:SS') as endDate,
    NULL as inDOD,
    -- TO_VARCHAR(PRP.DODINHOUSE, 'YYYY-MM-DD HH24:MI:SS') as inDOD, todo to be updated 
    PRP.ACTIVE_CANCER_FLAG as activeFlag,
    PRP.FIRST_TRTMNT_TYPE_KEY as firstTreatTypeKey,
    PRP.LAST_TRTMNT_TYPE_KEY as lastTreatTypeKey,
    COALESCE(PRP.OVRLPPNG_CANCER_FLAG, 'N') as overlapFlag,
    'EPIC' AS DATA_SOURCE_NAME,
    CURRENT_TIMESTAMP AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

FROM 
    PATH_RES_PMR PRP
JOIN  Candidate_Cohort c 
on c.MRN=PRP.MRN -- Filter out non-active cohort



{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(PRP.MRN) = lower(C.MRN))  
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
    order by PRP.MRN,SERVICE_DATE--,CASE_NAME todo to be updated 
{% endif %}

