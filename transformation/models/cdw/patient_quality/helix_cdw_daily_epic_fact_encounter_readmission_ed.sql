-- Model to load incremental data from FACT_ENCOUNTER_READMISSION_ED
-- if value of materialized is 'table' it will be a full load else it is 'incremental'

{{ log("Task Name..... :" ~ model.original_file_path, info=True) }}
{{ log("Target table name..... :" ~ this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_ENCOUNTER_READMISSION_ED',
    unique_key=['PATIENT_ID','INDEX_INPATIENT_ID','ER_VISIT_ID'],
    pre_hook=[
        "{{ get_materialization() }}",
        "{{ update_pre_data_load_task_run_stats(
            source('helix_analytics_de_proj_cdw','FACT_ENCOUNTER_READMISSION_INDX'),
            this,
            var('batch_name'),
            model.original_file_path,
            var('where_clause_source_col_name')
        ) }}",
        "{{ set_query_tagging() }}"
    ],
    post_hook=[
        "{{ update_last_updated_timestamp(this, model.original_file_path) }}",
        "{{ update_post_data_load_task_run_stats(
            this,
            var('batch_name'),
            model.original_file_path,
            'COMPLETED',
            'NA',
            var('where_clause_source_col_name')
        ) }}"
    ]
) }}

-- ======================================
-- BASE INDEX RECORDS
-- ======================================
WITH inx AS (
    SELECT *
    FROM {{ source('helix_analytics_de_proj_cdw','FACT_ENCOUNTER_READMISSION_INDX') }}
),
ercovid AS (
    SELECT DISTINCT ervisitid
    FROM {{ source('helix_analytics_de_proj_cdw','RA_ERVISITSICD10DX') }}
    WHERE icd10dxid = 400000560
      AND diagnosistypeid IN (2,3)
      AND is_active_yn='Y'
),
ipcovid AS (
    SELECT inpatientid
    FROM {{ source('helix_analytics_de_proj_cdw','RA_INPATIENTSICD10DX') }}
    WHERE icd10dxid = 400000560
      AND diagnosistypeid IN (2,3)
      AND is_active_yn='Y'
      AND (diagnosistypeid <> 3 OR nativepresentonadmissionid='1')
),
ed_base AS (
    SELECT DISTINCT
        i.PATIENT_ID,
        i.DISCH_DATE AS INDEX_DISCHARGE_DATE,
        er.TRIAGED AS ED_TRIAGE_DATE,
        er.DISCHARGED AS ED_DISCHARGED_DATE,
        er_inp.ADMITTED AS INPATIENT_ADMIT_DATE,
        er_inp.DISCHARGED AS DISCHARGED_DATE,
        TRUNC(er_inp.DISCHARGED) - TRUNC(er.TRIAGED) AS CMS_LENGTH_OF_STAY,
        CASE WHEN er_inp.INPATIENTID IS NULL THEN 0 ELSE 1 END AS IS_ADMIT_YN,
        CASE WHEN er_inp.INPATIENTID IS NOT NULL THEN
            TRUNC(
              CASE WHEN COALESCE(er_inp.DISCHARGED,SYSDATE) <= TRUNC(i.DISCH_DATE)+30
                   THEN COALESCE(er_inp.DISCHARGED,SYSDATE)
                   ELSE TRUNC(i.DISCH_DATE)+30 END
            ) - TRUNC(er.TRIAGED)
        ELSE .5 END AS EDAC_CONTRIBUTION,
        TRUNC(i.DISCH_DATE)+30 AS EDAC_END_DATE,
        i.INPATIENT_ID AS INDEX_INPATIENT_ID,
        er_inp.INPATIENTID AS INPATIENT_ID,
        er.ERVISITID AS ER_VISIT_ID,
        CASE WHEN (SYSDATE - i.DISCH_DATE) > 30 THEN 1 ELSE 0 END AS IS_EDAC_CLOSED_YN,
        i.INDX_ADM_ID AS INDEX_ADMIT_ID,
        i.INDX_ADM_GRP_ID AS INDEX_ADMIT_GROUP_ID,
        i.READM_MEASURE_TYPE_ID AS READMIT_MEASURE_TYPE_ID,
        (SELECT COALESCE(MAX(EDAC_ADMIT_ID),0)+ROW_NUMBER() OVER() FROM {{ this }}) AS EDAC_ADMIT_ID
    FROM inx i
    JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ADMISSION_INDEX_GROUP') }} grp
      ON i.INDX_ADM_GRP_ID=grp.INDX_ADM_GRP_ID
    JOIN {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} er
      ON i.PATIENT_ID=er.PATIENTID
     AND er.TRIAGED BETWEEN TRUNC(i.DISCH_DATE) AND TRUNC(i.DISCH_DATE)+30
     AND er.ERVISITID NOT IN (SELECT ervisitid FROM ercovid)
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER') }} er_inp
      ON er.ERVISITID=er_inp.ERVISITID
     AND er_inp.INPATIENTID NOT IN (SELECT inpatientid FROM ipcovid)
    LEFT JOIN {{ this }} ed
      ON i.PATIENT_ID=ed.PATIENT_ID 
     AND i.INPATIENT_ID=ed.INDEX_INPATIENT_ID 
     AND er.ERVISITID=ed.ER_VISIT_ID
    WHERE ed.EDAC_ADMIT_ID IS NULL
),

-- ======================================
-- RAD / IP incremental readmissions
-- ======================================
rad_ip AS (
    SELECT DISTINCT
        a.PATIENT_ID,
        a.DISCH_DATE AS INDEX_DISCHARGE_DATE,
        NULL AS ED_TRIAGE_DATE,
        NULL AS ED_DISCHARGED_DATE,
        b.ADM_DATE AS INPATIENT_ADMIT_DATE,
        b.DISCH_DATE AS DISCHARGED_DATE,
        TRUNC(b.DISCH_DATE) - TRUNC(b.ADM_DATE) AS CMS_LENGTH_OF_STAY,
        CASE WHEN b.INPATIENT_ID IS NULL THEN 0 ELSE 1 END AS IS_ADMIT_YN,
        CASE WHEN TRUNC(b.DISCH_DATE) > TRUNC(a.DISCH_DATE)+30
             THEN 30
             ELSE TRUNC(b.DISCH_DATE) - TRUNC(b.ADM_DATE)
        END AS EDAC_CONTRIBUTION,
        TRUNC(a.DISCH_DATE)+30 AS EDAC_END_DATE,
        a.INPATIENT_ID AS INDEX_INPATIENT_ID,
        b.INPATIENT_ID,
        NULL AS ER_VISIT_ID,
        CASE WHEN (SYSDATE - a.DISCH_DATE) > 30 THEN 1 ELSE 0 END AS IS_EDAC_CLOSED_YN,
        a.INDX_ADM_ID AS INDEX_ADMIT_ID,
        a.INDX_ADM_GRP_ID AS INDEX_ADMIT_GROUP_ID,
        a.READM_MEASURE_TYPE_ID AS READMIT_MEASURE_TYPE_ID,
        (SELECT COALESCE(MAX(EDAC_ADMIT_ID),0)+ROW_NUMBER() OVER() FROM {{ this }}) AS EDAC_ADMIT_ID
    FROM {{ source('helix_analytics_de_proj_cdw','FACT_ENCOUNTER_READMISSION_INDX') }} a
    JOIN {{ source('helix_analytics_de_proj_cdw','FACT_ENCOUNTER_READMISSION_RAD') }} b
      ON a.INDX_ADM_ID=b.INDX_ADM_ID
    LEFT JOIN {{ this }} ed
      ON b.INPATIENT_ID=ed.INPATIENT_ID
    WHERE ed.INPATIENT_ID IS NULL
),

-- ======================================
-- OBSERVATION update block
-- ======================================
obs_updates AS (
    SELECT
        s.ERVISITID AS ER_VISIT_ID,
        s.PATIENT_KEY AS PATIENT_ID,
        s.INDEX_INPATIENT_KEY AS INDEX_INPATIENT_ID,
        s.placed_obs AS OBS_START_DATE,
        s.inp_admit_order AS OBS_DISCHARGE_DATE,
        ROUND((s.inp_admit_order - s.placed_obs)*24,1) AS OBS_LENGTH_OF_STAY_HOURS,
        s.minnonid AS OBS_ORDER_NON_MED_ORDER_ID,
        (s.days+s.mod) AS OBS_CONTRIBUTION
    FROM cohort s
    JOIN {{ this }} ed
      ON s.ERVISITID=ed.ER_VISIT_ID 
     AND s.PATIENT_KEY=ed.PATIENT_ID 
     AND s.INDEX_INPATIENT_KEY=ed.INDEX_INPATIENT_ID
    WHERE ed.EDAC_ADMIT_ID IS NOT NULL
)

-- ======================================
-- FINAL OUTPUT
-- ======================================
SELECT 
    ed_base.*,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'), var('job_name')) }}
FROM ed_base

UNION ALL

SELECT 
    rad_ip.*,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'), var('job_name')) }}
FROM rad_ip

{% if is_incremental() %}
  WHERE {{ get_restartability_code(var('batch_name'), var('job_name')) }}
{% endif %}
