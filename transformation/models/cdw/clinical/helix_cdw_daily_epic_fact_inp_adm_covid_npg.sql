
--Model to load incremental data from Fact_inp_adm_covid_npg

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_INP_ADM_COVID_NPG',
    unique_key='PRIM_ENCOUNTER_CSN_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ORDER_RESULTS'),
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



WITH dts_to_rpt AS (
  SELECT
    TRUNC(ADD_MONTHS(CURRENT_DATE, 0), 'YEAR') AS STRT_DT,
    TRUNC(ADD_MONTHS(CURRENT_DATE, 0), 'DAY') AS END_DT
),

LABS AS (
  SELECT DISTINCT 
    X.PAT_ENC_CSN_ID,
    X.PAT_MRN_ID,
    X.RES_VLD_INSTANT,
    X.SPEC_DTM_COLLECTED
  FROM (
    SELECT DISTINCT
      PEH.PAT_ENC_CSN_ID,
      P.PAT_MRN_ID,
      RVA.RES_VLD_INSTANT,
      SPEC.SPEC_DTM_COLLECTED,
      RANK() OVER (
        PARTITION BY PEH.PAT_ENC_CSN_ID
        ORDER BY RES_VLD_INSTANT, PEH.PAT_ENC_CSN_ID
      ) AS RANK_A
    FROM {{ source('helix_analytics_de_proj_raw', 'RAW_RES_DB_MAIN') }} RES
    JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_SPEC_TEST_REL') }} SP
      ON RES.RES_SPECIMEN_ID = SP.SPECIMEN_ID AND SP.LINE = RES.TEST_LINE
    LEFT JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_SPEC_DB_MAIN') }} SPEC
      ON SP.SPECIMEN_ID = SPEC.SPECIMEN_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_TEST_MSTR_DB_MAIN') }} TST
      ON SP.SPEC_TST_ID = TST.TEST_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_RES_VLD_AUDIT') }} RVA
      ON RES.RESULT_ID = RVA.RESULT_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_ORDER_PROC') }} OP
      ON SP.SPEC_TST_ORDER_ID = OP.ORDER_PROC_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_ORDER_RESULTS') }} R
      ON OP.ORDER_PROC_ID = R.ORDER_PROC_ID
    JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC_HSP') }} PEH
      ON OP.PAT_ENC_CSN_ID = PEH.PAT_ENC_CSN_ID
    JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PATIENT') }} P
      ON RES.RES_EPT_PAT_ID = P.PAT_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_ZC_STAT_ABNORMS') }} ZR
      ON RES.RES_ABNORMAL_C = ZR.STAT_ABNORMS_C
    WHERE 1 = 1
      AND (
        TST.TEST_ID IN ({{ var('fact_adm_covid_npg')['TEST_ID'] }})
        OR (
          R.COMPONENT_ID IN ({{ var('fact_adm_covid_npg')['COMPONENT_ID'] }})
          AND UPPER(R.ORD_VALUE) IN ({{ var('fact_adm_covid_npg')['ORD_VALUE'] }})
        )
      )
      AND RVA.RES_VLD_INSTANT >= DATEADD(DAY, -{{ var('fact_adm_covid_npg')['noofdays_month'] }}, TO_DATE('{{ var('fact_adm_covid_npg')['LastRunDate'] }}', 'YYYYMMDD'))
      AND ZR.STAT_ABNORMS_C IN ({{ var('fact_adm_covid_npg')['STAT_ABNORMS_C'] }})
      AND OP.ORDER_STATUS_C <> '4'
      AND RVA.RES_VLD_STATUS_C = '{{ var('fact_adm_covid_npg')['RES_VLD_STATUS_C'] }}'
  ) X
  WHERE X.RANK_A = 1
),

EXT AS (
  SELECT DISTINCT
    OP.PAT_ENC_CSN_ID,
    R.ORD_VALUE,
    P.PAT_MRN_ID
  FROM {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_EAP") }} EAP
  JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_ORDER_PROC') }} OP
    ON EAP.PROC_ID = OP.PROC_ID
  JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_ORDER_RESULTS') }} R
    ON OP.ORDER_PROC_ID = R.ORDER_PROC_ID
  JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC_HSP') }} PEH
    ON R.PAT_ENC_CSN_ID = PEH.PAT_ENC_CSN_ID
  JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PATIENT') }} P
    ON PEH.PAT_ID = P.PAT_ID
  WHERE
    EAP.PROC_CODE = 'LAB5580' /* 'EXTERNAL - NOVEL CORONAVIRUS (SARS-COV-2 / COVID19)' */
    AND UPPER(R.ORD_VALUE) IN ({{ var('fact_adm_covid_npg')['ORD_VALUE_E'] }}) -- 'POSITIVE','DETECTED'
    AND CAST(OP.ORDER_INST AS DATE) >= DATEADD(DAY, -{{ var('fact_adm_covid_npg')['noofdays_month'] }}, TO_DATE('{{ var('fact_adm_covid_npg')['LastRunDate'] }}', 'YYYYMMDD'))
),

LAB_CSN AS (
  SELECT PAT_ENC_CSN_ID FROM LABS
  UNION
  SELECT PAT_ENC_CSN_ID FROM EXT
  -- Looks for Active Infection flag during an admission --
),



INF AS (
  SELECT DISTINCT
    P.PAT_MRN_ID,
    PEH.PAT_ENC_CSN_ID,
    COV_INF.ADD_LOCAL_DTTM,
    COV_INF.RESOLVE_LOCAL_DTTM,
    CASE 
      WHEN COV_INF.ADD_LOCAL_DTTM < TO_DATE('{{ var('fact_adm_covid_npg')['INF_ADD_LOCAL_DTTM'] }}', 'MM/DD/YYYY') THEN 1 
      ELSE 0 
    END AS CUTOFF
  FROM {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC_HSP') }} PEH
  JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PATIENT') }} P 
    ON PEH.PAT_ID = P.PAT_ID
  INNER JOIN (
    SELECT
      INF.PAT_ID,
      INF.INFECTION_TYPE_C,
      INF.ADD_LOCAL_DTTM,
      INF.RESOLVE_LOCAL_DTTM
    FROM {{  source('helix_analytics_de_proj_raw', 'RAW_INFECTIONS') }} INF
    WHERE INF.INFECTION_TYPE_C = 84 -- COVID-19 Positive infection flag
  ) COV_INF 
    ON COV_INF.PAT_ID = PEH.PAT_ID
  WHERE PEH.HOSP_ADMSN_TIME IS NOT NULL
    AND (
      -- Patient has been discharged
      (
        PEH.HOSP_DISCH_TIME IS NOT NULL
        AND (
          -- Infection added during encounter
          (COV_INF.ADD_LOCAL_DTTM BETWEEN PEH.HOSP_ADMSN_TIME AND PEH.HOSP_DISCH_TIME)
          -- Infection added before encounter ended and not yet resolved
          OR (COV_INF.RESOLVE_LOCAL_DTTM IS NULL AND COV_INF.ADD_LOCAL_DTTM <= PEH.HOSP_DISCH_TIME)
        )
      )
      OR
      -- Patient has yet to be discharged
      (
        PEH.HOSP_DISCH_TIME IS NULL
        AND (
          -- Infection added during encounter
          (COV_INF.ADD_LOCAL_DTTM >= PEH.HOSP_ADMSN_TIME)
          -- Infection added before encounter ended and not yet resolved
          OR (COV_INF.RESOLVE_LOCAL_DTTM IS NULL)
        )
      )
      OR
      -- Patient has been discharged and infection was resolved
      (
        PEH.HOSP_DISCH_TIME IS NOT NULL
        AND COV_INF.RESOLVE_LOCAL_DTTM IS NOT NULL
        AND (
          -- Infection resolved during encounter
          (COV_INF.RESOLVE_LOCAL_DTTM BETWEEN PEH.HOSP_ADMSN_TIME AND PEH.HOSP_DISCH_TIME)
          -- Infection added before encounter ended and resolved after discharge
          OR (COV_INF.ADD_LOCAL_DTTM <= PEH.HOSP_DISCH_TIME AND COV_INF.RESOLVE_LOCAL_DTTM >= PEH.HOSP_DISCH_TIME)
        )
      )
      OR
      -- Patient has yet to be discharged and infection has been resolved
      (
        PEH.HOSP_DISCH_TIME IS NULL
        AND COV_INF.RESOLVE_LOCAL_DTTM IS NOT NULL
        AND (
          -- Infection added during encounter
          (COV_INF.ADD_LOCAL_DTTM >= PEH.HOSP_ADMSN_TIME)
          -- Infection resolved after patient admission
          OR (COV_INF.RESOLVE_LOCAL_DTTM >= PEH.HOSP_ADMSN_TIME)
        )
      )
    )
),
--Looks for COVID ICD 10 as coded by Billing teams--
ICD AS (
  SELECT DISTINCT
    HAR.PRIM_ENC_CSN_ID AS PAT_ENC_CSN_ID
  FROM {{ source('helix_analytics_de_proj_raw', 'RAW_HSP_ACCOUNT') }} HAR
  INNER JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_HSP_ACCT_DX_LIST') }} DX
    ON HAR.HSP_ACCOUNT_ID = DX.HSP_ACCOUNT_ID
  INNER JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_EDG') }} EDG
    ON DX.DX_ID = EDG.DX_ID
  WHERE EDG.REF_BILL_CODE = '{{ var('fact_adm_covid_npg')['REF_BILL_CODE'] }}' -- e.g., 'U07.1'
),
-- Ventilator type Invasive/NonInvasive

VENT_TYPE AS (
  SELECT PAT_ENC_CSN_ID,RECORDED_TIME,VENT_TYPE
  FROM (
    SELECT PAT_ENC_CSN_ID,RECORDED_TIME,
      MIN(
        CASE 
          WHEN VENT_TYPE = 1 THEN 'INVASIVE'
          WHEN VENT_TYPE = 2 THEN 'NON-INVASIVE'
        END
      ) AS VENT_TYPE,
      DENSE_RANK() OVER (
        PARTITION BY PAT_ENC_CSN_ID 
        ORDER BY VENT_TYPE, RECORDED_TIME
      ) AS RANK
    FROM (
      SELECT 
        PEH.PAT_ENC_CSN_ID,
        MIN(Meas.RECORDED_TIME) AS RECORDED_TIME,
        CASE 
          WHEN MEAS.FLO_MEAS_ID = '{{ var('fact_adm_covid_npg')['FLO_MEAS_ID1'] }}' AND MEAS.MEAS_VALUE IS NOT NULL THEN 1
          WHEN MEAS.FLO_MEAS_ID IN ({{ var('fact_adm_covid_npg')['FLO_MEAS_ID2'] }}) THEN 2
        END AS VENT_TYPE
      FROM {{ source('helix_analytics_de_proj_raw', 'RAW_IP_FLWSHT_MEAS') }} MEAS
      JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_IP_FLWSHT_REC') }} REC 
        ON REC.FSD_ID = MEAS.FSD_ID
      JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC_HSP') }} PEH 
        ON PEH.INPATIENT_DATA_ID = REC.INPATIENT_DATA_ID
      WHERE 1 = 1
        AND CAST(PEH.INP_ADM_DATE AS DATE) >= DATEADD(DAY, -{{ var('fact_adm_covid_npg')['noofdays_month'] }}, TO_DATE('{{ var('fact_adm_covid_npg')['LastRunDate'] }}', 'YYYYMMDD'))
        -- AND PEH.INP_ADM_DATE <= TO_DATE('2024-06-01', 'YYYYMMDD')
        AND MEAS.FLO_MEAS_ID IN ({{ var('fact_adm_covid_npg')['FLO_MEAS_ID3'] }})
      GROUP BY 
        PEH.PAT_ENC_CSN_ID,
        CASE 
          WHEN MEAS.FLO_MEAS_ID = '{{ var('fact_adm_covid_npg')['FLO_MEAS_ID1'] }}' AND MEAS.MEAS_VALUE IS NOT NULL THEN 1
          WHEN MEAS.FLO_MEAS_ID IN ({{ var('fact_adm_covid_npg')['FLO_MEAS_ID2'] }}) THEN 2
        END
    )
    GROUP BY 
      PAT_ENC_CSN_ID,
      RECORDED_TIME,
      VENT_TYPE
  )
  WHERE RANK = 1
),

--Combines all COVID flags--

COV_PAT AS (
  SELECT PAT_ENC_CSN_ID FROM LABS
  UNION
  SELECT PAT_ENC_CSN_ID FROM EXT
  UNION
  SELECT PAT_ENC_CSN_ID FROM INF
  -- WHERE CUTOFF=1
  -- UNION
  -- SELECT PAT_ENC_CSN_ID FROM ICD
),


--Main query begins--
CTE as (
SELECT DISTINCT
  Y.PAT_MRN_ID,
  Y.HSP_ACCOUNT_ID,
  Y.PAT_ENC_CSN_ID,
  Y.PRIM_ENC_CSN_ID,

  CASE WHEN CO.PAT_ENC_CSN_ID IS NOT NULL THEN 'YES' ELSE NULL END AS COVID_PATIENT_FLAG,
  CASE WHEN INF.PAT_ENC_CSN_ID IS NOT NULL THEN 'YES' ELSE NULL END AS COVID_INF_FLAG,
  CASE WHEN ICD.PAT_ENC_CSN_ID IS NOT NULL THEN 'YES' ELSE NULL END AS COVID_ICD_CODE,
  CASE WHEN L.PAT_ENC_CSN_ID IS NOT NULL THEN 'YES' ELSE NULL END AS COVID_LAB_POSITIVE,

  LABS.RES_VLD_INSTANT AS FIRST_LAB_POSITIVE,
  LABS.SPEC_DTM_COLLECTED,
--   ROUND(LABS.SPEC_DTM_COLLECTED - Y.HOSP_ADMSN_TIME) AS Days_Lab_Admsn,
    ROUND(DATEDIFF('day', Y.HOSP_ADMSN_TIME, LABS.SPEC_DTM_COLLECTED)) AS Days_Lab_Admsn,
  Y.ADD_LINE_1,
  Y.ADD_LINE_2,
  Y.CITY,
  Y.COUNTY,
  Y.STATE,
  Y.ZIP,
  Y.BIRTH_DATE,
  Y.GENDER,
  Y.ETHNIC_GRP_NM,
  Y.RACE,
  TRUNC(MONTHS_BETWEEN(Y.HOSP_ADMSN_TIME, Y.BIRTH_DATE) / 12) AS AGE,

  Y.HOSP_ADMSN_TIME,
  Y.HOSP_DISCH_TIME,
  ROUND(Y.HOSP_DISCH_TIME - Y.INP_ADM_DATE) AS LENGTH_OF_STAY,
  Y.DISCH_DISPOSITION,
  Y.PATIENT_CLASS,
  Y.ACCOUNT_CLASS,

  CASE
    WHEN UPPER(Y.PATIENT_CLASS) = 'OUTPATIENT' THEN OP_LOC
    WHEN Y.PATIENT_CLASS IS NULL THEN OP_LOC
    ELSE IP_LOC
  END AS LOC_NAME,

  CASE
    WHEN UPPER(Y.PATIENT_CLASS) = 'OUTPATIENT' THEN Y.OP_DEP_SG
    WHEN Y.PATIENT_CLASS IS NULL THEN Y.OP_DEP_SG
    ELSE Y.IP_DEP_SG
  END AS DEPARTMENT_SG,

  Y.ADT_ADM_LOC,
  Y.ADT_ADM_DEP,
  Y.DISCH_LOC,
  Y.DISCH_DEP,

  ICU.INIT_ICU_IN_DTTM,
  ICU.INIT_ICU_OUT_DTTM,
  ICU.INIT_ICU_LOS,
  ICU.DEPARTMENT_NAME AS INIT_ICU_DEPT,
  ICU.TOTAL_ICU_LOS,
  ICU.NUM_ICU_EVENTS,

  VT.VENT_TYPE,
  COALESCE(VT.RECORDED_TIME, VENT.INIT_VENT_START_DTTM) AS INIT_VENT_START_DTTM,
  VENT.INIT_VENT_END_DTTM,
  VENT.INIT_VENT_LOS,
  VENT.DEPARTMENT_NAME AS INIT_VENT_DEPT,
  VENT.TOTAL_VENT_LOS,
  VENT.NUM_VENT_EVENTS,

  Y.BMI,
  Y.LAST_MODIFIED_DATE,

  CASE WHEN DIA.PAT_ENC_CSN_ID IS NOT NULL THEN 'YES' END AS RRT_FLAG
  -- ,DIA.HD, DIA.CVVHD, DIA.CVVH, DIA.CAPD, DIA.CCPD, DIA.SLED, DIA.UF
FROM
  (
  SELECT DISTINCT
    PE.PAT_ID,
    P.PAT_MRN_ID,
    PEH.PAT_ENC_CSN_ID,
    HSP.PRIM_ENC_CSN_ID,
    PEH.HSP_ACCOUNT_ID,

    SG1.NAME AS OP_DEP_SG,
    LOCO.LOC_NAME AS OP_LOC,
    SG2.NAME AS IP_DEP_SG,
    LOCI.LOC_NAME AS IP_LOC,

    ADM_DEP.DEPARTMENT_NAME AS ADT_ADM_DEP,
    ADM_LOC.LOC_NAME AS ADT_ADM_LOC,
    DEPI.DEPARTMENT_NAME AS DISCH_DEP,
    LOCI.LOC_NAME AS DISCH_LOC,

    COALESCE(DISCH.NAME, D.NAME) AS DISCH_DISPOSITION,

    P.ADD_LINE_1,
    P.ADD_LINE_2,
    P.CITY,
    ZST.NAME AS STATE,
    ZCC.NAME AS COUNTY,
    P.ZIP,
    P.BIRTH_DATE,
    ZCS.NAME AS GENDER,
    ZET.NAME AS ETHNIC_GRP_NM,
    R.RACE,
    BMI.BMI,

    PEH.INP_ADM_DATE,
    COALESCE(PEH.INP_ADM_DATE, PEH.HOSP_ADMSN_TIME) AS HOSP_ADMSN_TIME,
    PEH.HOSP_DISCH_TIME,
    ZPC.NAME AS PATIENT_CLASS,
    AC.NAME AS ACCOUNT_CLASS,
    PE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
  FROM {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC') }} PE
    INNER JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC_HSP') }} PEH
        ON PE.PAT_ENC_CSN_ID = PEH.PAT_ENC_CSN_ID
    INNER JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PATIENT') }} P
        ON PEH.PAT_ID = P.PAT_ID AND P.IS_TEST_PAT_YN = 'N'
    INNER JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_HSP_ACCOUNT') }} HSP
        ON PEH.HSP_ACCOUNT_ID = HSP.HSP_ACCOUNT_ID
        AND PEH.PAT_ENC_CSN_ID = HSP.PRIM_ENC_CSN_ID

    LEFT JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_ZC_PATIENT_STATUS') }} DISCH
        ON HSP.PATIENT_STATUS_C = DISCH.PATIENT_STATUS_C
    LEFT JOIN {{ source("helix_analytics_de_proj_raw", "RAW_ZC_DISCH_DISP") }} D
        ON PEH.DISCH_DISP_C = D.DISCH_DISP_C
    LEFT JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_ZC_STATE') }} ZST
        ON P.STATE_C = ZST.STATE_C
    LEFT JOIN {{ source("helix_analytics_de_proj_raw", "RAW_ZC_COUNTY") }} ZCC
        ON P.COUNTY_C = ZCC.COUNTY_C
    LEFT JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_ETHNIC_GROUP') }} ZET
        ON P.ETHNIC_GROUP_C = ZET.ETHNIC_GROUP_C
    LEFT JOIN {{ source("helix_analytics_de_proj_raw", "RAW_ZC_SEX") }} ZCS
        ON P.SEX_C = ZCS.RCPT_MEM_SEX_C
    LEFT JOIN (
      SELECT PAT_ID, BMI
      FROM (
        SELECT PAT_ID,BMI,CONTACT_DATE,
          RANK() OVER (
            PARTITION BY PAT_ID
            ORDER BY CONTACT_DATE DESC, BMI
          ) AS RANK_A
        FROM {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC') }} WHERE BMI IS NOT NULL
      )
      WHERE RANK_A = 1
    ) BMI
    ON PE.PAT_ID = BMI.PAT_ID
    LEFT JOIN (
      SELECT
        R.PAT_ID,R.RACE
      FROM (
        SELECT
          PR.PAT_ID,PR.PATIENT_RACE_C,Z.NAME AS RACE,
          RANK() OVER (
            PARTITION BY PR.PAT_ID
            ORDER BY PR.LINE DESC
          ) AS RANK_A
        FROM  {{ source('helix_analytics_de_proj_raw', 'RAW_PATIENT_RACE') }} PR
        LEFT JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_ZC_PATIENT_RACE') }} Z
          ON PR.PATIENT_RACE_C = Z.PATIENT_RACE_C
      ) R
      WHERE R.RANK_A = 1
    ) R
    ON P.PAT_ID = R.PAT_ID

    LEFT JOIN {{ source("helix_analytics_de_proj_raw", "RAW_ZC_ACCT_BASECLS_HA") }} ZPC
      ON HSP.ACCT_BASECLS_HA_C = ZPC.ACCT_BASECLS_HA_C
    LEFT JOIN {{ source("helix_analytics_de_proj_raw", "RAW_ZC_ACCT_CLASS_HA") }} AC
        ON HSP.ACCT_CLASS_HA_C = AC.ACCT_CLASS_HA_C
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_dep") }} DEPO
        ON PE.DEPARTMENT_ID = DEPO.DEPARTMENT_ID
    /* DEP 7181 Logic */
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_dep") }} DEPO_SG
        ON DEPO.DEPARTMENT_ID = DEPO_SG.DEPARTMENT_ID
    LEFT JOIN {{ source("helix_analytics_de_proj_raw", "RAW_ZC_SERVICE_GROUPER") }} SG1
        ON DEPO_SG.SERVICE_GROUPER_C = SG1.SERVICE_GROUPER_C
    LEFT JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_LOC') }} LOCO
        ON DEPO.REV_LOC_ID = LOCO.LOC_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_dep") }}   DEPI
        ON PEH.DEPARTMENT_ID = DEPI.DEPARTMENT_ID
    /* DEP 7181 Logic */
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_dep") }}  DEPI_SG
        ON DEPI.DEPARTMENT_ID = DEPI_SG.DEPARTMENT_ID
    LEFT JOIN {{ source("helix_analytics_de_proj_raw", "RAW_ZC_SERVICE_GROUPER") }} SG2
        ON DEPI_SG.SERVICE_GROUPER_C = SG2.SERVICE_GROUPER_C
    LEFT JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_LOC') }} LOCI
        ON DEPI.REV_LOC_ID = LOCI.LOC_ID
    /* ADT Department and Location */
    LEFT JOIN {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_ADT") }} ADT
        ON HSP.PRIM_ENC_CSN_ID = ADT.PAT_ENC_CSN_ID AND ADT.EVENT_TYPE_C = 1 AND ADT.EVENT_SUBTYPE_C <> 2
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_dep") }} ADM_DEP
        ON ADT.DEPARTMENT_ID = ADM_DEP.DEPARTMENT_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_LOC') }} ADM_LOC
        ON ADM_DEP.REV_LOC_ID = ADM_LOC.LOC_ID
    WHERE
      DATE_TRUNC('DAY', PEH.INP_ADM_DATE) >= DATEADD(DAY, -{{ var('fact_adm_covid_npg')['noofdays_month'] }}, TO_DATE('{{ var('fact_adm_covid_npg')['LastRunDate'] }}', 'YYYYMMDD')) 
      AND HSP.ACCT_BASECLS_HA_C = 1 /* Inpatient*/
  )Y
  LEFT JOIN LABS 
    ON Y.PAT_ENC_CSN_ID = LABS.PAT_ENC_CSN_ID
  LEFT JOIN LAB_CSN L 
    ON Y.PAT_ENC_CSN_ID = L.PAT_ENC_CSN_ID
  LEFT JOIN INF 
    ON Y.PAT_ENC_CSN_ID = INF.PAT_ENC_CSN_ID
  LEFT JOIN ICD 
    ON Y.PAT_ENC_CSN_ID = ICD.PAT_ENC_CSN_ID
  LEFT JOIN VENT_TYPE VT
    ON Y.PAT_ENC_CSN_ID = VT.PAT_ENC_CSN_ID
  LEFT JOIN COV_PAT CO 
    ON Y.PAT_ENC_CSN_ID = CO.PAT_ENC_CSN_ID
  LEFT JOIN (
    SELECT
      MAIN.PAT_ENC_CSN_ID,
      MAIN.IN_DTTM AS INIT_ICU_IN_DTTM,
      MAIN.OUT_DTTM AS INIT_ICU_OUT_DTTM,
    --   ROUND(MAIN.OUT_DTTM - MAIN.IN_DTTM, 2) AS INIT_ICU_LOS,
        ROUND(DATEDIFF('SECOND', MAIN.IN_DTTM, MAIN.OUT_DTTM) / 86400.0, 2) AS INIT_ICU_LOS,
      MAIN.DEPARTMENT_NAME,
      ROUND(LOS.LOS, 2) AS TOTAL_ICU_LOS,
      NUM.TOT AS NUM_ICU_EVENTS
    FROM (
      -- Initial ICU event per encounter
      SELECT
        X.PAT_ENC_CSN_ID,X.IN_DTTM,X.OUT_DTTM,X.DEPARTMENT_NAME
      FROM (
        SELECT
          ICU.PAT_ENC_CSN_ID,ICU.IN_DTTM,ICU.OUT_DTTM,DEP.DEPARTMENT_NAME,
          RANK() OVER (
            PARTITION BY ICU.PAT_ENC_CSN_ID
            ORDER BY ICU.IN_DTTM, ICU.PAT_ENC_CSN_ID
          ) AS RANK_A
        FROM {{ source("helix_analytics_de_proj_raw", "RAW_F_PAT_ICU_LOCATION") }} ICU
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_dep") }} DEP
          ON ICU.DEPARTMENT_ID = DEP.DEPARTMENT_ID
        WHERE DATE_TRUNC('DAY', ICU.IN_DTTM) >= DATEADD(DAY, -{{ var('fact_adm_covid_npg')['noofdays_month'] }}, TO_DATE('{{ var('fact_adm_covid_npg')['LastRunDate'] }}', 'YYYYMMDD'))
        -- AND TRUNC(ICU.IN_DTTM) <= TO_DATE('2024-06-01','YYYYMMDD')
      ) X
      WHERE X.RANK_A = 1
    ) MAIN
    LEFT JOIN (
      -- Total ICU LOS per encounter
      SELECT
        PAT_ENC_CSN_ID,SUM(LOS) AS LOS
      FROM (
        SELECT
          PAT_ENC_CSN_ID,
        --   (OUT_DTTM - IN_DTTM) AS LOS
            DATEDIFF('day', IN_DTTM, OUT_DTTM)  AS LOS
        FROM (
          SELECT
            ICU.PAT_ENC_CSN_ID,ICU.IN_DTTM,ICU.OUT_DTTM
          FROM {{ source("helix_analytics_de_proj_raw", "RAW_F_PAT_ICU_LOCATION") }} ICU
          WHERE DATE_TRUNC('DAY', ICU.IN_DTTM) >= DATEADD(DAY, -{{ var('fact_adm_covid_npg')['noofdays_month'] }}, TO_DATE('{{ var('fact_adm_covid_npg')['LastRunDate'] }}', 'YYYYMMDD'))
          -- AND TRUNC(ICU.IN_DTTM) <= TO_DATE('2024-06-01','YYYYMMDD')
        )
      )
      GROUP BY PAT_ENC_CSN_ID
    ) LOS
      ON MAIN.PAT_ENC_CSN_ID = LOS.PAT_ENC_CSN_ID
    LEFT JOIN (
      -- Number of ICU events per encounter
      SELECT
        PAT_ENC_CSN_ID,MAX(RANK_A) AS TOT
      FROM (
        SELECT
          ICU.PAT_ENC_CSN_ID,
          RANK() OVER (
            PARTITION BY ICU.PAT_ENC_CSN_ID
            ORDER BY ICU.IN_DTTM, ICU.PAT_ENC_CSN_ID
          ) AS RANK_A
        FROM {{ source("helix_analytics_de_proj_raw", "RAW_F_PAT_ICU_LOCATION") }} ICU
        WHERE DATE_TRUNC('DAY', ICU.IN_DTTM) >= DATEADD(DAY, -{{ var('fact_adm_covid_npg')['noofdays_month'] }}, TO_DATE('{{ var('fact_adm_covid_npg')['LastRunDate'] }}', 'YYYYMMDD'))
        -- AND TRUNC(ICU.IN_DTTM) <= TO_DATE('{{ var('fact_adm_covid_npg')['LastRunDate'] }}','YYYYMMDD')
        ORDER BY ICU.PAT_ENC_CSN_ID
      )
      GROUP BY PAT_ENC_CSN_ID
    ) NUM
      ON MAIN.PAT_ENC_CSN_ID = NUM.PAT_ENC_CSN_ID
  ) ICU
  ON Y.PAT_ENC_CSN_ID = ICU.PAT_ENC_CSN_ID

  LEFT JOIN (
  SELECT
    MAIN.PAT_ENC_CSN_ID,
    MAIN.VENT_START_DTTM AS INIT_VENT_START_DTTM,
    MAIN.VENT_END_DTTM AS INIT_VENT_END_DTTM,
    -- ROUND(MAIN.VENT_END_DTTM - MAIN.VENT_START_DTTM, 2) AS INIT_VENT_LOS,
    ROUND(DATEDIFF('second', MAIN.VENT_START_DTTM, MAIN.VENT_END_DTTM) / 86400.0,2) AS INIT_VENT_LOS,
    MAIN.DEPARTMENT_NAME,
    ROUND(LOS.LOS, 2) AS TOTAL_VENT_LOS,
    NUM.TOT AS NUM_VENT_EVENTS
  FROM (
    -- Initial vent event per encounter
    SELECT
      X.PAT_ENC_CSN_ID,
      X.VENT_START_DTTM,
      X.VENT_END_DTTM,
      X.DEPARTMENT_NAME
    FROM (
      SELECT
        PEH.PAT_ENC_CSN_ID,
        V.VENT_START_DTTM,
        V.VENT_END_DTTM,
        DEP.DEPARTMENT_NAME,
        RANK() OVER (
          PARTITION BY PEH.PAT_ENC_CSN_ID
          ORDER BY V.VENT_START_DTTM, PEH.PAT_ENC_CSN_ID ASC
        ) AS RANK_A
      FROM {{ source("helix_analytics_de_proj_raw", "RAW_F_VENT_EPISODES") }} V
      LEFT JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC_HSP') }} PEH ON V.INPATIENT_DATA_ID = PEH.INPATIENT_DATA_ID
      LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_dep") }} DEP ON PEH.DEPARTMENT_ID = DEP.DEPARTMENT_ID
      WHERE DATE_TRUNC('DAY', V.VENT_START_DTTM) >= DATEADD(DAY, -{{ var('fact_adm_covid_npg')['noofdays_month'] }}, TO_DATE('{{ var('fact_adm_covid_npg')['LastRunDate'] }}', 'YYYYMMDD'))
      -- AND TRUNC(V.VENT_START_DTTM) <= TO_DATE('2024-06-01','YYYYMMDD')
    ) X
    WHERE X.RANK_A = 1
  ) MAIN
  LEFT JOIN (
    -- Total vent LOS per encounter
    SELECT
      PAT_ENC_CSN_ID,
      SUM(LOS) AS LOS
    FROM (
      SELECT
        PAT_ENC_CSN_ID,
        -- (VENT_END_DTTM - VENT_START_DTTM) AS LOS
        DATEDIFF('day', VENT_START_DTTM, VENT_END_DTTM) AS LOS
      FROM (
        SELECT
          PEH.PAT_ENC_CSN_ID,
          V.VENT_START_DTTM,
          V.VENT_END_DTTM
        FROM {{source("helix_analytics_de_proj_raw", "RAW_F_VENT_EPISODES") }} V
        LEFT JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC_HSP') }} PEH ON V.INPATIENT_DATA_ID = PEH.INPATIENT_DATA_ID
        WHERE DATE_TRUNC('DAY', V.VENT_START_DTTM) >= DATEADD(DAY, -{{ var('fact_adm_covid_npg')['noofdays_month'] }}, TO_DATE('{{ var('fact_adm_covid_npg')['LastRunDate'] }}', 'YYYYMMDD'))
        -- AND TRUNC(V.VENT_START_DTTM) <= TO_DATE('2024-06-01','YYYYMMDD')
      )
    )
    GROUP BY PAT_ENC_CSN_ID
  ) LOS
    ON MAIN.PAT_ENC_CSN_ID = LOS.PAT_ENC_CSN_ID
  LEFT JOIN (
    -- Number of vent events per encounter
    SELECT
      PAT_ENC_CSN_ID,
      MAX(RANK_A) AS TOT
    FROM (
      SELECT
        PEH.PAT_ENC_CSN_ID,
        RANK() OVER (
          PARTITION BY PEH.PAT_ENC_CSN_ID
          ORDER BY V.VENT_START_DTTM, PEH.PAT_ENC_CSN_ID
        ) AS RANK_A
      FROM {{ source("helix_analytics_de_proj_raw", "RAW_F_VENT_EPISODES") }} V
      LEFT JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC_HSP') }} PEH ON V.INPATIENT_DATA_ID = PEH.INPATIENT_DATA_ID
      WHERE DATE_TRUNC('DAY', V.VENT_START_DTTM) >= DATEADD(DAY, -{{ var('fact_adm_covid_npg')['noofdays_month'] }}, TO_DATE('{{ var('fact_adm_covid_npg')['LastRunDate'] }}', 'YYYYMMDD'))
      -- AND TRUNC(V.VENT_START_DTTM) <= TO_DATE('2024-06-01','YYYYMMDD')
      ORDER BY PEH.PAT_ENC_CSN_ID
    )
    GROUP BY PAT_ENC_CSN_ID
  ) NUM
    ON MAIN.PAT_ENC_CSN_ID = NUM.PAT_ENC_CSN_ID
) VENT
ON Y.PAT_ENC_CSN_ID = VENT.PAT_ENC_CSN_ID

LEFT JOIN (
            SELECT
                PAT_ENC_CSN_ID,
                'HEMODIALYSIS INPATIENT' AS HD,
                'CONTINUOUS VENOVENOUS HEMODIAFILTRATION' AS CVVHD,
                'CONTINUOUS VENOVENOUS HEMODIALYSIS' AS CVVH,
                'CONTINUOUS AMBULATORY PERITONEAL DIALYSIS' AS CAPD,
                'CONTINUOUS CYCLER PERITONEAL DIALYSIS' AS CCPD,
                'SUSTAINED LOW EFFICIENCY DIALYSIS' AS SLED,
                'ULTRAFILTRATION' AS UF
            FROM (
                SELECT *
                FROM (
                    SELECT
                        OP.PAT_ENC_CSN_ID,
                        OP.DESCRIPTION
                    FROM
                        {{ source('helix_analytics_de_proj_raw', 'RAW_ORDER_PROC') }} OP
                        JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC_HSP') }} PEH
                            ON OP.PAT_ENC_CSN_ID = PEH.PAT_ENC_CSN_ID
                    WHERE
                        OP.PROC_ID IN (3232, 102618, 299, 102614, 301, 291, 295)
                        AND DATE_TRUNC('DAY', OP.ORDER_INST) >= DATEADD(DAY, -{{ var('fact_adm_covid_npg')['noofdays_month'] }}, TO_DATE('{{ var('fact_adm_covid_npg')['LastRunDate'] }}', 'YYYYMMDD'))
                        -- AND DATE_TRUNC('DAY', OP.ORDER_INST) <= TO_DATE('20240610','YYYYMMDD')
                        AND OP.ORDER_TYPE_C = '46'
                        AND OP.ORDER_STATUS_C = '5'
                        AND PEH.INP_ADM_DATE IS NOT NULL
                )
                PIVOT (
                    COUNT(DESCRIPTION) FOR DESCRIPTION IN (
                        'HEMODIALYSIS INPATIENT',
                        'CONTINUOUS VENOVENOUS HEMODIAFILTRATION',
                        'CONTINUOUS VENOVENOUS HEMODIALYSIS',
                        'CONTINUOUS AMBULATORY PERITONEAL DIALYSIS',
                        'CONTINUOUS CYCLER PERITONEAL DIALYSIS',
                        'SUSTAINED LOW EFFICIENCY DIALYSIS',
                        'ULTRAFILTRATION'
                    )
                )
            )

) dia
ON y.pat_enc_csn_id = dia.pat_enc_csn_id

)





        
SELECT 
    CTE.PAT_MRN_ID AS PATIENT_MRN_ID,
    CTE.HSP_ACCOUNT_ID AS HSP_ACCOUNT_ID,
    CTE.PAT_ENC_CSN_ID AS PATIENT_ENCOUNTER_CSN_ID,
    CTE.PRIM_ENC_CSN_ID AS PRIM_ENCOUNTER_CSN_ID,
    CTE.COVID_PATIENT_FLAG AS COVID_PATIENT_FLAG,
    CTE.COVID_INF_FLAG AS COVID_INF_FLAG,
    CTE.COVID_ICD_CODE AS COVID_ICD_CODE,
    CTE.COVID_LAB_POSITIVE AS COVID_LAB_POSITIVE,
    CTE.FIRST_LAB_POSITIVE AS FIRST_LAB_POSITIVE,
    CTE.SPEC_DTM_COLLECTED AS SPECIMEN_DTM_COLLECTED,
    CTE.DAYS_LAB_ADMSN AS DAYS_LAB_ADMISSION,
    CTE.ADD_LINE_1 AS ADD_LINE_1,
    CTE.ADD_LINE_2 AS ADD_LINE_2,
    CTE.CITY AS CITY,
    CTE.COUNTY AS COUNTY,
    CTE.STATE AS STATE,
    CTE.ZIP AS ZIP_CODE,
    CTE.BIRTH_DATE AS BIRTH_DATE,
    CTE.GENDER AS GENDER,
    CTE.ETHNIC_GRP_NM AS ETHNIC_GROUP_NAME,
    CTE.RACE AS RACE,
    CTE.AGE AS AGE,
    CTE.HOSP_ADMSN_TIME AS HOSP_ADMISSION_TIME,
    CTE.HOSP_DISCH_TIME AS HOSP_DISCHARGE_TIME,
    CTE.LENGTH_OF_STAY AS LENGTH_OF_STAY,
    CTE.DISCH_DISPOSITION AS DISCHARGE_DISPOSITION,
    CTE.PATIENT_CLASS AS PATIENT_CLASS,
    CTE.ACCOUNT_CLASS AS ACCOUNT_CLASS,
    CTE.LOC_NAME AS LOCATION_NAME,
    CTE.DEPARTMENT_SG AS DEPARTMENT_SG,
    CTE.ADT_ADM_LOC AS ADT_ADMIT_LOC,
    CTE.ADT_ADM_DEP AS ADT_ADMIT_DEP,
    CTE.DISCH_LOC AS DISCHARGE_LOC,
    CTE.DISCH_DEP AS DISCHARGE_DEP,
    CTE.INIT_ICU_IN_DTTM AS INITIAL_ICU_IN_DATETIME,
    CTE.INIT_ICU_OUT_DTTM AS INITIAL_ICU_OUT_DATETIME,
    CTE.INIT_ICU_LOS AS INITIAL_ICU_LENGTH_OF_STAY,
    CTE.INIT_ICU_DEPT AS INITIAL_ICU_DEPARTMENT,
    CTE.TOTAL_ICU_LOS AS TOTAL_ICU_LENGTH_OF_STAY,
    CTE.NUM_ICU_EVENTS AS NUMERATOR_ICU_EVENTS,
    CTE.VENT_TYPE AS VENT_TYPE,
    CTE.INIT_VENT_START_DTTM AS INITIAL_VENT_START_DATETIME,
    CTE.INIT_VENT_END_DTTM AS INITIAL_VENT_END_DATETIME,
    CTE.INIT_VENT_LOS AS INITIAL_VENT_LENGTH_OF_STAY,
    CTE.INIT_VENT_DEPT AS INITIAL_VENT_DEPARTMENT,
    CTE.TOTAL_VENT_LOS AS TOTAL_VENT_LENGTH_OF_STAY,
    CTE.NUM_VENT_EVENTS AS NUMERATOR_VENT_EVENTS,
    CTE.BMI AS BMI,
    CTE.RRT_FLAG AS RENAL_REPLACEMENT_THERAPY,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE

{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_INP_ADM_COVID_NPG.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        