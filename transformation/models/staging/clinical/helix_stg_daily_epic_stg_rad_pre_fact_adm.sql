-- Model to load incremental data for STG_RAD_PRE_FACT_ADM
-- If materialized = 'table' it will be a full load; otherwise it runs incremental

{{ config(
    materialized='incremental',
    alias='STG_RAD_PRE_FACT_ADM',
    unique_key='CAND_INCL_EXCL_ADM_ID',
    pre_hook=[
        "{% if not is_incremental() %}TRUNCATE TABLE IF EXISTS {{ this }}{% endif %}"
    ],
    post_hook=[
        "{{ update_last_updated_timestamp(this, model.original_file_path) }}"
    ]
) }}

-- =======================
-- NAC Candidate Include/Exclude
-- =======================
WITH CAND_INCL_EXCL AS (
    SELECT 
        P.CAND_INCL_EXCL_ADM_ID,
        P.ADM_DIS_GRP_ID,
        P.MRN,
        P.INPATIENT_ID,
        P.INDX_ADM_DIS_GRP_ID,
        P.PATIENT_ID,
        P.NATIVE_ACCT_NUM_ID,
        P.ADM_DATE,
        P.ADM_DATE_KEY,
        P.DISCH_DATE,
        P.DISCH_DATE_KEY,
        P.SAMEDAY_FLAG,
        P.PRMRY_ICD_DX_VER_NUM,
        P.PRMRY_ICD_DX_ID,
        P.PRMRY_ICD_SX_VER_NUM,
        P.PRMRY_ICD_SX_ID,
        P.PROVIDER_ID,
        P.AGE,
        P.CMS_YN,
        P.INSURANCE_ID,
        P.PREV_INPATIENT_ID,
        P.PREV_NATIVE_ACCT_NUM_ID,
        P.PREV_DISCH_DATE,
        P.ER_VISIT_ID,
        P.ADM_NS_ID,
        P.DISCH_NS_ID,
        P.DISPOSITION_ID,
        P.DRG_ID,
        P.FACILITY_ID,
        P.ADM_ATTEND_ID,
        P.DISCH_ATTEND_ID,
        P.SERVICE_ID,
        P.INDX_CAND_INCL_IND,
        P.SOURCESYSTEM,
        P.ETL_UPDATE_KEY,
        P.ETL_DELETE_FLAG,
        P.ETL_DELETE_DTTM,
        P.ETL_CREATE_JOB_ID,
        P.ETL_CREATE_DTTM,
        P.ETL_UPDATE_JOB_ID,
        P.ETL_UPDATE_DTTM,
        P.ETL_PROCESS,
        NVL(
          FIRST_VALUE(NULLIF(P.INDX_ADM_DIS_GRP_ID,0)) 
          IGNORE NULLS OVER(PARTITION BY P.MRN, P.ADM_DIS_GRP_ID ORDER BY P.INDX_ADM_DIS_GRP_ID
          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
          P.INDX_ADM_DIS_GRP_ID
        ) AS CARRY_INDX_ADM_DIS_GRP_ID
    FROM {{ source('helix_analytics_de_proj_stg','STG_RAD_CAND_INCL_EXCL_ADM') }} P
    WHERE P.ADM_DIS_GRP_ID IN (
        SELECT ADM_DIS_GRP_ID
        FROM {{ source('helix_analytics_de_proj_cdw','DIM_READMISSION_DISPOSITION_GROUP') }}
        WHERE PROCESS_FLAG='Y' AND ADM_DIS_GRP_TYPE='NAC'
    )
),

-- join to ICD detail
BASE AS (
    SELECT 
        CAND.*,
        ICD.MEDICAL_TYPE_CODE,
        ICD.ICD_VER_NUM,
        ICD.ICD_POS,
        ICD.DIAGNOSIS_TYPE_ID,
        ICD.ICD_CODE
    FROM CAND_INCL_EXCL CAND
    JOIN {{ source('helix_analytics_de_proj_stg','STG_RAD_ADM_ICD') }} ICD
      ON CAND.INPATIENT_ID=ICD.INPATIENT_ID
    WHERE CAND.CARRY_INDX_ADM_DIS_GRP_ID IN (
        SELECT ADM_DIS_GRP_ID
        FROM {{ source('helix_analytics_de_proj_cdw','DIM_READMISSION_DISPOSITION_GROUP') }}
        WHERE PROCESS_FLAG='Y' AND ADM_DIS_GRP_TYPE='NAC'
    )
),

-- planned admission flags
FLAGS AS (
    SELECT 
        B.CAND_INCL_EXCL_ADM_ID,
        SUM(IFF(DIM.PLANNED_COND_ID=1 AND B.DIAGNOSIS_TYPE_ID IS NULL,1,0)) AS C_SX_YN,
        SUM(IFF(DIM.PLANNED_COND_ID=2 AND B.DIAGNOSIS_TYPE_ID=2 AND DIM.ICD_CODE_USAGE_ID=2,1,0)) AS D_DX_YN,
        SUM(IFF(DIM.PLANNED_COND_ID=3 AND B.DIAGNOSIS_TYPE_ID IS NULL,1,0)) AS F1_SX_YN,
        SUM(IFF(DIM.PLANNED_COND_ID=4 AND B.DIAGNOSIS_TYPE_ID=2 AND DIM.ICD_CODE_USAGE_ID=2,1,0)) AS F2_DX_YN
    FROM BASE B
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_RAD_PLANNED_ADM_ICD') }} DIM
      ON DIM.ADM_DIS_GRP_ID = B.ADM_DIS_GRP_ID
     AND DIM.MEDICAL_TYPE_CODE = B.MEDICAL_TYPE_CODE
     AND DIM.ICD_VER_NUM = B.ICD_VER_NUM
     AND DIM.ICD_CODE = B.ICD_CODE
    GROUP BY B.CAND_INCL_EXCL_ADM_ID
),

FINAL AS (
    SELECT 
        B.*,
        F.C_SX_YN,
        F.D_DX_YN,
        F.F1_SX_YN,
        F.F2_DX_YN,
        IFF(F.D_DX_YN>=1 OR F.C_SX_YN>=1,1,
            IFF(F.F1_SX_YN>=1 AND F.F2_DX_YN=0,1,0)
        ) AS PLANNED_ADM_YN,
        {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    FROM BASE B
    LEFT JOIN FLAGS F ON B.CAND_INCL_EXCL_ADM_ID=F.CAND_INCL_EXCL_ADM_ID
)

SELECT * FROM FINAL

{% if is_incremental() %}
  WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
