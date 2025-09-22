-- Model to load incremental data for STG_RAD_PRE_FACT_ADM
-- If materialized = 'table' it will be a full load; otherwise it runs incremental

{{ config(
    materialized='incremental',
    alias='STG_RAD_FACT_INDX_ADM',
    unique_key='CAND_INCL_EXCL_ADM_ID',
    post_hook=[
        "
        UPDATE {{ source('helix_analytics_de_proj_stg', 'STG_RAD_PRE_FACT_ADM') }} AS PRE
        SET ADM_TYPE_ID = FACT.ADM_TYPE_ID
        FROM {{ this }} AS FACT
        WHERE PRE.CAND_INCL_EXCL_ADM_ID = FACT.CAND_INCL_EXCL_ADM_ID
        "
    ]
) }}

WITH covid AS (
    SELECT a.inpatient_id
    FROM {{ source('helix_analytics_de_proj_stg','STG_RAD_PRE_FACT_ADM') }} a
    JOIN {{ source('helix_analytics_de_proj_stg','RA_INPATIENTSICD10DX') }} b
      ON a.INPATIENT_ID = b.inpatientid
    WHERE b.icd10dxid = 400000560
      AND b.diagnosistypeid = 3
      AND b.nativepresentonadmissionid = '1'
      AND a.adm_dis_grp_id IN (21,22,23,24)
      AND b.is_active_yn = 'Y'
)

SELECT DISTINCT
    PFACT.CAND_INCL_EXCL_ADM_ID,
    PFACT.ADM_DIS_GRP_ID,
    PFACT.MRN,
    PFACT.INPATIENT_ID,
    ADM.ADM_TYPE_ID,
    PFACT.INDX_ADM_DIS_GRP_ID,
    PFACT.PATIENT_ID,
    PFACT.NATIVE_ACCT_NUM_ID,
    PFACT.ADM_DATE,
    PFACT.ADM_DATE_KEY,
    PFACT.DISCH_DATE,
    PFACT.DISCH_DATE_KEY,
    PFACT.SAMEDAY_FLAG,
    PFACT.PRMRY_ICD_DX_VER_NUM,
    PFACT.PRMRY_ICD_DX_ID,
    PFACT.PRMRY_ICD_SX_VER_NUM,
    PFACT.PRMRY_ICD_SX_ID,
    PFACT.PROVIDER_ID,
    PFACT.AGE,
    PFACT.CMS_YN,
    PFACT.INSURANCE_ID,
    PFACT.PLANNED_ADM_YN AS PLANNED_ADM_IND,
    PFACT.ER_VISIT_ID,
    PFACT.ADM_NS_ID,
    PFACT.DISCH_NS_ID,
    PFACT.DISPOSITION_ID,
    PFACT.DRG_ID,
    PFACT.FACILITY_ID,
    PFACT.ADM_ATTEND_ID,
    PFACT.DISCH_ATTEND_ID,
    PFACT.SERVICE_ID,
    PFACT.INDX_CAND_INCL_IND,
    WIN.READM_WIN_ID,
    LAG(PFACT.DISCH_DATE,1) OVER (
        PARTITION BY PFACT.MRN, PFACT.ADM_DIS_GRP_ID
        ORDER BY PFACT.DISCH_DATE
    ) AS PREV_INDX_DISDATE,
    {{ get_ts_usr_acname(var('batch_name'), var('job_name')) }}
FROM {{ source('helix_analytics_de_proj_stg','STG_RAD_PRE_FACT_ADM') }} PFACT
CROSS JOIN {{ source('helix_analytics_de_proj_cdw','DIM_READMISSION_WINDOW') }} WIN
CROSS JOIN {{ source('helix_analytics_de_proj_cdw','DIM_RAD_ADM_TYPE') }} ADM
WHERE PFACT.ADM_DIS_GRP_ID IN (21,22)
  AND WIN.DEFAULT_FLAG = 'Y'
  AND PFACT.INDX_CAND_INCL_IND = 1
  AND ADM.ADM_TYPE_ID = 3
  AND PFACT.INPATIENT_ID NOT IN (SELECT INPATIENT_ID FROM covid)

{% if is_incremental() %}
  AND {{ get_restartability_code(var('batch_name'), var('job_name')) }}
{% endif %}

ORDER BY PFACT.MRN, PFACT.ADM_DIS_GRP_ID, PFACT.DISCH_DATE
