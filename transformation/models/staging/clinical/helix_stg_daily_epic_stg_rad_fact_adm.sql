-- STG_RAD_FACT_ADM
-- One model covering:
--  A) Full load logic (ADM_TYPE_ID=1) from STG_RAD_PRE_FACT_ADM + STG_RAD_FACT_INDX_ADM
--  B) Incremental COVID logic (ADM_TYPE_ID=3) restricted to specified groups and COVID Dx

{% set type1_grp_ids = var('type1_grp_ids', [21, 22]) %}
{% set covid_grp_ids = var('covid_grp_ids', [30, 31, 32, 33, 34]) %}
{% set do_update_prefact_adm = var('update_prefact_adm', false) %}

{{ config(
  materialized='incremental',
  alias='STG_RAD_FACT_ADM',
  unique_key='ADM_ID',
  pre_hook=[
    "{% if not is_incremental() %}TRUNCATE TABLE IF EXISTS {{ this }}{% endif %}"
  ],
  post_hook=[
    "{% if " ~ do_update_prefact_adm ~ " %}\
    UPDATE {{ source('helix_analytics_de_proj_stg','STG_RAD_PRE_FACT_ADM') }} P
       SET ADM_TYPE_ID = M.ADM_TYPE_ID
      FROM {{ this }} M
     WHERE P.CAND_INCL_EXCL_ADM_ID = M.CAND_INCL_EXCL_ADM_ID;{% endif %}"
  ]
) }}


WITH
/* ---------------------------
   Base pre-fact + index-join
   --------------------------- */
PFACT AS (
  SELECT *
  FROM {{ source('helix_analytics_de_proj_stg','STG_RAD_PRE_FACT_ADM') }}
),
F1 AS (
  SELECT *
  FROM {{ source('helix_analytics_de_proj_stg','STG_RAD_FACT_INDX_ADM') }}
),

/* ======================================================
   PART A: Full logic (ADM_TYPE_ID = 1), groups in type1
   ====================================================== */
F2_ADM_LOGIC1 AS (
  SELECT
      P.CAND_INCL_EXCL_ADM_ID,
      P.ADM_DIS_GRP_ID,
      P.PATIENT_ID,
      P.MRN,
      P.INPATIENT_ID,
      P.INDX_ADM_DIS_GRP_ID,
      F.INDX_ADM_ID,
      P.NATIVE_ACCT_NUM_ID,
      P.AGE,
      P.ADM_DATE,
      P.ADM_DATE_KEY,
      P.ADM_NS_ID,
      P.DISCH_NS_ID,
      P.DISCH_DATE,
      P.DISCH_DATE_KEY,
      P.DISCH_ATTEND_ID,
      P.ER_VISIT_ID,
      P.DISPOSITION_ID,
      P.DRG_ID,
      P.FACILITY_ID,
      P.INSURANCE_ID,
      P.ADM_ATTEND_ID,
      P.SERVICE_ID,
      P.PRMRY_ICD_DX_VER_NUM,
      P.PRMRY_ICD_DX_ID,
      P.PRMRY_ICD_SX_VER_NUM,
      P.PRMRY_ICD_SX_ID,
      P.PROVIDER_ID,
      P.CMS_YN,
      P.PLANNED_ADM_YN,
      LAG(P.DISCH_DATE) OVER (PARTITION BY P.MRN, P.ADM_DIS_GRP_ID ORDER BY P.DISCH_DATE) AS PREV_INDX_DISDATE,
      CASE WHEN F.INDX_ADM_ID IS NOT NULL THEN P.DISCH_DATE ELSE NULL END AS DISDATE_DERIVE,
      COALESCE(
        LAST_VALUE(NULLIF(F.INDX_ADM_ID,0)) IGNORE NULLS
          OVER (PARTITION BY P.MRN, P.ADM_DIS_GRP_ID ORDER BY P.DISCH_DATE
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
        F.INDX_ADM_ID
      ) AS CARRY_INDX_ADM_ID
  FROM PFACT P
  LEFT JOIN F1 F
    ON P.INPATIENT_ID = F.INPATIENT_ID
   AND P.ADM_DIS_GRP_ID = F.ADM_DIS_GRP_ID
  WHERE P.ADM_DIS_GRP_ID IN ({{ type1_grp_ids | join(',') }})
),
FINAL_A AS (
  SELECT
      L.CAND_INCL_EXCL_ADM_ID,
      L.ADM_DIS_GRP_ID,
      L.MRN,
      L.INPATIENT_ID,
      A.ADM_TYPE_ID,
      L.INDX_ADM_DIS_GRP_ID,
      L.PATIENT_ID,
      L.NATIVE_ACCT_NUM_ID,
      L.ADM_DATE,
      L.ADM_DATE_KEY,
      L.DISCH_DATE,
      L.DISCH_DATE_KEY,
      CASE
        WHEN TRUNC(L.ADM_DATE) = TRUNC(COALESCE(L.PREV_INDX_DISDATE, DATEADD(DAY, 100000, CURRENT_DATE())))
         AND L.CARRY_INDX_ADM_ID =
             LAG(L.CARRY_INDX_ADM_ID) OVER (PARTITION BY L.MRN, L.ADM_DIS_GRP_ID ORDER BY L.DISCH_DATE)
          THEN 'Y' ELSE 'N'
      END AS SAME_DAY_ADM_FLG,
      L.PRMRY_ICD_DX_VER_NUM,
      L.PRMRY_ICD_DX_ID,
      L.PRMRY_ICD_SX_VER_NUM,
      L.PRMRY_ICD_SX_ID,
      L.PROVIDER_ID,
      L.AGE,
      L.CMS_YN,
      L.INSURANCE_ID,
      L.INDX_ADM_ID,
      COALESCE(
        LAST_VALUE(NULLIF(L.DISDATE_DERIVE, DATEADD(DAY, 100000, CURRENT_DATE()))) IGNORE NULLS
          OVER (PARTITION BY L.MRN, L.ADM_DIS_GRP_ID ORDER BY L.DISCH_DATE
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
        L.DISDATE_DERIVE
      ) AS INDX_DISCH_DT,
      L.CARRY_INDX_ADM_ID,
      LAG(L.CARRY_INDX_ADM_ID) OVER (PARTITION BY L.MRN, L.ADM_DIS_GRP_ID ORDER BY L.DISCH_DATE) AS PREV_INDX_ADM_ID,
      W.READM_WIN_ID,
      ROW_NUMBER() OVER (PARTITION BY L.CARRY_INDX_ADM_ID ORDER BY L.DISCH_DATE) AS VALID_READM_SEQ,
      L.PLANNED_ADM_YN AS PLANNED_ADM_IND,
      L.ER_VISIT_ID,
      L.ADM_NS_ID,
      L.DISCH_NS_ID,
      L.DISPOSITION_ID,
      L.DRG_ID,
      L.FACILITY_ID,
      L.ADM_ATTEND_ID,
      L.DISCH_ATTEND_ID,
      L.SERVICE_ID
  FROM F2_ADM_LOGIC1 L
  CROSS JOIN {{ source('helix_analytics_de_proj_cdw','DIM_READMISSION_WINDOW') }} W
  CROSS JOIN {{ source('helix_analytics_de_proj_cdw','DIM_RAD_ADM_TYPE') }} A
  WHERE W.DEFAULT_FLAG = 'Y'
    AND A.ADM_TYPE_ID   = 1
),
TYPE1_RESULT AS (
  SELECT
      CAND_INCL_EXCL_ADM_ID,
      ADM_DIS_GRP_ID,
      MRN,
      INPATIENT_ID,
      ADM_TYPE_ID,
      INDX_ADM_DIS_GRP_ID,
      PATIENT_ID,
      NATIVE_ACCT_NUM_ID,
      ADM_DATE,
      ADM_DATE_KEY,
      DISCH_DATE,
      DISCH_DATE_KEY,
      PRMRY_ICD_DX_VER_NUM,
      PRMRY_ICD_DX_ID,
      PRMRY_ICD_SX_VER_NUM,
      PRMRY_ICD_SX_ID,
      PROVIDER_ID,
      AGE,
      CMS_YN,
      INSURANCE_ID,
      INDX_ADM_ID,
      READM_WIN_ID,
      PLANNED_ADM_IND,
      ER_VISIT_ID,
      ADM_NS_ID,
      DISCH_NS_ID,
      DISPOSITION_ID,
      DRG_ID,
      FACILITY_ID,
      ADM_ATTEND_ID,
      DISCH_ATTEND_ID,
      SERVICE_ID
  FROM FINAL_A
  WHERE SAME_DAY_ADM_FLG = 'N'
    AND CARRY_INDX_ADM_ID = PREV_INDX_ADM_ID
    AND VALID_READM_SEQ >= 2
    AND INDX_ADM_ID IS NULL
    AND COALESCE(PLANNED_ADM_IND, 0) <> 1
    AND TRUNC(ADM_DATE) <= DATEADD(DAY, 30, TRUNC(INDX_DISCH_DT))
),

/* ==========================================================
   PART B: Incremental COVID logic (ADM_TYPE_ID = 3)
   ========================================================== */
COVID_BASE AS (
  SELECT
      P.*,
      COALESCE(
        LAST_VALUE(NULLIF(F.INDX_ADM_ID,0)) IGNORE NULLS
          OVER (PARTITION BY P.MRN, P.ADM_DIS_GRP_ID ORDER BY P.DISCH_DATE
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
        -1
      ) AS CARRY_INDX_ADM_ID
  FROM PFACT P
  LEFT JOIN F1 F
    ON P.INPATIENT_ID = F.INPATIENT_ID
   AND P.ADM_DIS_GRP_ID = F.ADM_DIS_GRP_ID
  WHERE P.INDX_CAND_INCL_IND = 0
    AND P.ADM_DIS_GRP_ID IN ({{ covid_grp_ids | join(',') }})
),
COVID_ONLY AS (
  SELECT B.*
  FROM COVID_BASE B
  INNER JOIN {{ source('helix_analytics_de_proj_cdw','DIM_HWR_DIAGNOSIS_EXCLUSION') }} INDX
          ON INDX.EDW_ICD_ID = B.PRMRY_ICD_DX_ID
         AND INDX.MEDICAL_TYPE_CODE = 'DX'
         AND INDX.SPECIALTY_COHORT = 'COVID-19'
),
TYPE3_RESULT AS (
  SELECT DISTINCT
      B.CAND_INCL_EXCL_ADM_ID,
      B.ADM_DIS_GRP_ID,
      B.MRN,
      B.INPATIENT_ID,
      A.ADM_TYPE_ID,
      B.INDX_ADM_DIS_GRP_ID,
      B.PATIENT_ID,
      B.NATIVE_ACCT_NUM_ID,
      B.ADM_DATE,
      B.ADM_DATE_KEY,
      B.DISCH_DATE,
      B.DISCH_DATE_KEY,
      B.PRMRY_ICD_DX_VER_NUM,
      B.PRMRY_ICD_DX_ID,
      B.PRMRY_ICD_SX_VER_NUM,
      B.PRMRY_ICD_SX_ID,
      B.PROVIDER_ID,
      B.AGE,
      B.CMS_YN,
      B.INSURANCE_ID,
      B.CARRY_INDX_ADM_ID AS INDX_ADM_ID,
      W.READM_WIN_ID,
      B.PLANNED_ADM_YN    AS PLANNED_ADM_IND,
      B.ER_VISIT_ID,
      B.ADM_NS_ID,
      B.DISCH_NS_ID,
      B.DISPOSITION_ID,
      B.DRG_ID,
      B.FACILITY_ID,
      B.ADM_ATTEND_ID,
      B.DISCH_ATTEND_ID,
      B.SERVICE_ID
  FROM COVID_ONLY B
  CROSS JOIN {{ source('helix_analytics_de_proj_cdw','DIM_READMISSION_WINDOW') }} W
  CROSS JOIN {{ source('helix_analytics_de_proj_cdw','DIM_RAD_ADM_TYPE') }} A
  WHERE W.DEFAULT_FLAG = 'Y'
    AND A.ADM_TYPE_ID   = 3
),

/* ==========================================================
   UNION of A (full) and B (COVID incremental)
   ========================================================== */
UNIONED AS (
  {% if not is_incremental() %}
  SELECT * FROM TYPE1_RESULT
  UNION ALL
  {% endif %}
  SELECT * FROM TYPE3_RESULT
)

SELECT
  (
    {% if is_incremental() %}
      COALESCE((SELECT MAX(ADM_ID) FROM {{ this }}), 0)
    {% else %} 0 {% endif %}
  )
  + ROW_NUMBER() OVER (ORDER BY MRN, ADM_DIS_GRP_ID, DISCH_DATE, CAND_INCL_EXCL_ADM_ID) AS ADM_ID,

  CAND_INCL_EXCL_ADM_ID,
  ADM_DIS_GRP_ID,
  MRN,
  INPATIENT_ID,
  ADM_TYPE_ID,
  INDX_ADM_DIS_GRP_ID,
  PATIENT_ID,
  NATIVE_ACCT_NUM_ID,
  ADM_DATE,
  ADM_DATE_KEY,
  DISCH_DATE,
  DISCH_DATE_KEY,
  PRMRY_ICD_DX_VER_NUM,
  PRMRY_ICD_DX_ID,
  PRMRY_ICD_SX_VER_NUM,
  PRMRY_ICD_SX_ID,
  PROVIDER_ID,
  AGE,
  CMS_YN,
  INSURANCE_ID,
  INDX_ADM_ID,
  READM_WIN_ID,
  PLANNED_ADM_IND,
  ER_VISIT_ID,
  ADM_NS_ID,
  DISCH_NS_ID,
  DISPOSITION_ID,
  DRG_ID,
  FACILITY_ID,
  ADM_ATTEND_ID,
  DISCH_ATTEND_ID,
  SERVICE_ID
FROM UNIONED
{% if is_incremental() %}
WHERE ADM_DATE > (SELECT COALESCE(MAX(ADM_DATE),'1900-01-01') FROM {{ this }})
{% endif %}
;
