-- Model to load incremental data for STG_RAD_FACT_READM
-- If materialized = 'table' it will be a full load; otherwise it runs incremental

{{ config(
    materialized='incremental',
    alias='STG_RAD_FACT_READM',
    unique_key='CAND_INCL_EXCL_ADM_ID',
    pre_hook=[
        "{% if not is_incremental() %}TRUNCATE TABLE IF EXISTS {{ this }}{% endif %}"
    ],
    post_hook=[
        "
        -- Update Pre Fact ADM with new Adm Type
        UPDATE {{ source('helix_analytics_de_proj_stg','STG_RAD_PRE_FACT_ADM') }} AS PRE
        SET ADM_TYPE_ID = FACT.ADM_TYPE_ID
        FROM {{ this }} FACT
        WHERE PRE.CAND_INCL_EXCL_ADM_ID = FACT.CAND_INCL_EXCL_ADM_ID;

        -- Update Index Fact with readmission details
        UPDATE {{ source('helix_analytics_de_proj_stg','STG_RAD_FACT_INDX_ADM') }} AS INDX
        SET ADM_TYPE_ID   = FACT.ADM_TYPE_ID,
            READM_IND     = FACT.READM_IND,
            DAYS_TO_READM = DATE_DIFF(TRUNC(FACT.ADM_DATE), TRUNC(FACT.INDX_DISCH_DT), 'DD')
        FROM {{ this }} FACT
        WHERE INDX.INDX_ADM_ID = FACT.CARRY_INDX_ADM_ID;
        "
    ]
) }}

WITH F2_ADM_LOGIC1 AS (
    SELECT 
        PFACT2.CAND_INCL_EXCL_ADM_ID,
        PFACT2.ADM_DIS_GRP_ID,
        PFACT2.PATIENT_ID,
        PFACT2.MRN,
        PFACT2.INPATIENT_ID,
        PFACT2.INDX_ADM_DIS_GRP_ID,
        F1.INDX_ADM_ID,
        PFACT2.NATIVE_ACCT_NUM_ID,
        PFACT2.AGE,
        PFACT2.ADM_DATE,
        PFACT2.ADM_DATE_KEY,
        PFACT2.ADM_NS_ID,
        PFACT2.DISCH_NS_ID,
        PFACT2.DISCH_DATE,
        PFACT2.DISCH_DATE_KEY,
        PFACT2.DISCH_ATTEND_ID,
        PFACT2.ER_VISIT_ID,
        PFACT2.DISPOSITION_ID,
        PFACT2.DRG_ID,
        PFACT2.FACILITY_ID,
        PFACT2.INSURANCE_ID,
        PFACT2.ADM_ATTEND_ID,
        PFACT2.SERVICE_ID,
        PFACT2.PRMRY_ICD_DX_VER_NUM,
        PFACT2.PRMRY_ICD_DX_ID,
        PFACT2.PRMRY_ICD_SX_VER_NUM,
        PFACT2.PRMRY_ICD_SX_ID,
        PFACT2.PROVIDER_ID,
        PFACT2.AGE,
        PFACT2.CMS_YN,
        PFACT2.ETL_DELETE_FLAG,
        PFACT2.ETL_DELETE_DTTM,
        PFACT2.ETL_CREATE_JOB_ID,
        PFACT2.ETL_CREATE_DTTM,
        PFACT2.ETL_PROCESS,
        PFACT2.PLANNED_ADM_YN,
        LAG(PFACT2.DISCH_DATE,1) OVER (PARTITION BY PFACT2.MRN, PFACT2.ADM_DIS_GRP_ID ORDER BY PFACT2.DISCH_DATE) AS PREV_INDX_DISDATE,
        CASE WHEN F1.INDX_ADM_ID IS NOT NULL THEN PFACT2.DISCH_DATE END AS DISDATE_DERIVE,
        NVL(
          LAST_VALUE(NULLIF(F1.INDX_ADM_ID,0) IGNORE NULLS)
          OVER(PARTITION BY PFACT2.MRN, PFACT2.ADM_DIS_GRP_ID ORDER BY PFACT2.DISCH_DATE ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
          F1.INDX_ADM_ID
        ) AS CARRY_INDX_ADM_ID
    FROM {{ source('helix_analytics_de_proj_stg','STG_RAD_PRE_FACT_ADM') }} PFACT2
    LEFT JOIN {{ source('helix_analytics_de_proj_stg','STG_RAD_FACT_INDX_ADM') }} F1
      ON PFACT2.INPATIENT_ID = F1.INPATIENT_ID
     AND PFACT2.ADM_DIS_GRP_ID = F1.ADM_DIS_GRP_ID 
     AND PFACT2.ADM_DIS_GRP_ID IN (21,22)
),

covid AS (
    SELECT a.inpatient_id
    FROM {{ source('helix_analytics_de_proj_stg','STG_RAD_PRE_FACT_ADM') }} a
    JOIN {{ source('helix_analytics_de_proj_stg','RA_INPATIENTSICD10DX') }} b
      ON a.INPATIENT_ID = b.inpatientid
    WHERE b.icd10dxid = 400000560
      AND b.diagnosistypeid = 3
      AND b.nativepresentonadmissionid = '1'
      AND a.adm_dis_grp_id IN (21,22,23,24)
      AND b.is_active_yn='Y'
),

primary AS (
    SELECT 
        F2.CAND_INCL_EXCL_ADM_ID,
        F2.ADM_DIS_GRP_ID,
        F2.MRN,
        F2.INPATIENT_ID,
        ADM.ADM_TYPE_ID,
        F2.INDX_ADM_DIS_GRP_ID,
        F2.PATIENT_ID,
        F2.NATIVE_ACCT_NUM_ID,
        F2.ADM_DATE,
        F2.ADM_DATE_KEY,
        F2.DISCH_DATE,
        F2.DISCH_DATE_KEY,
        CASE 
          WHEN TRUNC(ADM_DATE) = TRUNC(NVL(PREV_INDX_DISDATE,SYSDATE+100000)) 
           AND CARRY_INDX_ADM_ID = LAG(CARRY_INDX_ADM_ID, 1) OVER (PARTITION BY MRN,ADM_DIS_GRP_ID ORDER BY DISCH_DATE)
          THEN 'Y' ELSE 'N' END AS SAME_DAY_ADM_FLG,
        F2.PRMRY_ICD_DX_VER_NUM,
        F2.PRMRY_ICD_DX_ID,
        F2.PRMRY_ICD_SX_VER_NUM,
        F2.PRMRY_ICD_SX_ID,
        F2.PROVIDER_ID,
        F2.AGE,
        F2.CMS_YN,
        F2.INSURANCE_ID,
        F2.INDX_ADM_ID,
        NVL(
          LAST_VALUE(NULLIF(DISDATE_DERIVE,SYSDATE+100000) IGNORE NULLS)
          OVER(PARTITION BY MRN,ADM_DIS_GRP_ID ORDER BY DISCH_DATE ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
          DISDATE_DERIVE
        ) AS INDX_DISCH_DT,
        F2.CARRY_INDX_ADM_ID,
        LAG(CARRY_INDX_ADM_ID, 1) OVER (PARTITION BY MRN,ADM_DIS_GRP_ID ORDER BY DISCH_DATE) AS PREV_INDX_ADM_ID,
        WIN.READM_WIN_ID,
        ROW_NUMBER() OVER (PARTITION BY CARRY_INDX_ADM_ID ORDER BY DISCH_DATE) AS VALID_READM_SEQ,
        F2.PLANNED_ADM_YN,
        F2.ER_VISIT_ID,
        F2.ADM_NS_ID,
        F2.DISCH_NS_ID,
        F2.DISPOSITION_ID,
        F2.DRG_ID,
        F2.FACILITY_ID,
        F2.ADM_ATTEND_ID,
        F2.DISCH_ATTEND_ID,
        F2.SERVICE_ID,
        F2.ETL_DELETE_FLAG,
        F2.ETL_DELETE_DTTM,
        F2.ETL_CREATE_JOB_ID,
        F2.ETL_CREATE_DTTM,
        F2.ETL_PROCESS,
        {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    FROM F2_ADM_LOGIC1 F2
    CROSS JOIN {{ source('helix_analytics_de_proj_cdw','DIM_READMISSION_WINDOW') }} WIN 
    CROSS JOIN {{ source('helix_analytics_de_proj_cdw','DIM_RAD_ADM_TYPE') }} ADM
    WHERE WIN.DEFAULT_FLAG='Y' 
      AND ADM.ADM_TYPE_ID=1 
      AND F2.ADM_DIS_GRP_ID IN (21,22)
      AND F2.PRMRY_ICD_DX_ID NOT IN (400000560)  -- exclude COVID primary
)

SELECT *
FROM primary
WHERE INPATIENT_ID NOT IN (SELECT inpatient_id FROM covid)
  AND SAME_DAY_ADM_FLG = 'N'
  AND CARRY_INDX_ADM_ID = PREV_INDX_ADM_ID
  AND VALID_READM_SEQ = 2
  AND INDX_ADM_ID IS NULL
  AND PLANNED_ADM_YN <> 1
  AND TRUNC(ADM_DATE) <= ADD_TO_DATE(TRUNC(INDX_DISCH_DT), 'D', 30)
{% if is_incremental() %}
  AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
ORDER BY DISCH_DATE
