
--Model to load incremental data from STG_CLARITY_CANCER_CENTER_PROCEDURE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CANCER_CENTER_PROCEDURE',
    unique_key='PAT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_CLARITY_CANCER_CENTER_PROCEDURE'),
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

WITH MEDRECNUMS AS (
    SELECT DISTINCT PAT.MRN
    FROM {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT') }} FACT1
    JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT') }} PAT ON FACT1.PATIENT_ID=PAT.PATIENT_ID_SK
),
CTE as (
SELECT
    SURG.PAT_ID,
    SURG.PAT_MRN_ID,
    SURG.PAT_NAME,
    SURG.HSP_ACCT_ID,
    SURG.BILLING_DX_LINE,
    SURG.BILLING_DX_ID,
    SURG.BILLING_DX_CODE,
    SURG.BILLING_DX_DESC,
    ICD10.CANCER_TYPE,
    ICD10.TUMOR_SITE,
    SURG.PAT_ENC_CSN_ID,
    SURG.ENC_TYPE,
    SURG.ADT_PAT_CLASS,
    SURG.HOSP_ADMSN_TIME,
    SURG.HOSP_DISCH_TIME,
    SURG.LOG_ID,
    SURG.SURGERY_DATE,
    SURG.PANEL,
    SURG.OR_PROC_LINE,
    SURG.OR_PROC_ID,
    SURG.PROC_NAME,
    COPL.BUCKETS AS OR_PROC_BUCKET,
    SURG.OR_PROV_LINE,
    SURG.OR_PROV_ID,
    SURG.PROV_NAME,
    SURG.PROV_TYPE,
    SURG.OR_PROV_ROLE,
    SURG.SERVICE_C,
    SURG.OR_PROV_SERVICE,
    SURG.BENEFIT_PLAN_ID,
    SURG.BENEFIT_PLAN_NAME,
    SURG.LOC_ID,
    OLL.LOCATION_NAME as LOC_NAME,
    OLL.LOCATION_TYPE as LOC_TYPE,
    SURG.BIRTH_DATE,
    SURG.AGE,
    SURG.SEX,
    SURG.ADDRESS,
    SURG.CITY,
    SURG.STATE,
    SURG.COUNTY,
    SURG.INTRDSCPLNRY_TEAM,
    FACT1.DAY_ZERO_DATE,
    FACT1.CASE_NAME,
    ROW_NUMBER() OVER (PARTITION BY SURG.PAT_MRN_ID,SURG.LOG_ID,SURG.OR_PROC_ID,SURG.HSP_ACCT_ID,SURG.PAT_ENC_CSN_ID ORDER BY SURG.PAT_MRN_ID,SURG.LOG_ID,SURG.OR_PROC_ID,SURG.HSP_ACCT_ID,SURG.PAT_ENC_CSN_ID ) AS ROW_NUM,
    SURG.CASE_REQUEST_ORDER_DATETIME,
    SURG.PROCEDURE_FINISHED_DTTM,
    SURG.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE
    ----//EDW COLUMNS------------------------------
FROM {{ ref("helix_stg_daily_epic_stg_clarity_clarity_cancer_center_procedure") }} SURG
    JOIN MEDRECNUMS MRNS  ON SURG.PAT_MRN_ID=MRNS.MRN
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_CENTER_DIAGNOSIS') }}  ICD10 
    ON NVL(REGEXP_REPLACE(SURG.BILLING_DX_CODE, '[[:PUNCT:]]'),' ')=ICD10.ICD10_CODE-- CANCER DXS
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_CENTER_PROCEDURE') }}  COPL 
    ON SURG.OR_PROC_ID=COPL.OR_PROCEDURE_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_OR_LOCATION') }} OLL 
    ON SURG.LOC_ID=OLL.LOCATION_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT') }} FACT1 
    ON SURG.CASE_NUM=FACT1.CASE_NAME
)


SELECT 
    CTE.PAT_ID AS PAT_ID,
    CTE.PAT_MRN_ID AS PAT_MRN_ID,
    CTE.PAT_NAME AS PAT_NAME,
    CTE.HSP_ACCT_ID AS HSP_ACCT_ID,
    CTE.BILLING_DX_LINE AS BILLING_DX_LINE,
    CTE.BILLING_DX_ID AS BILLING_DX_ID,
    CTE.BILLING_DX_CODE AS BILLING_DX_CODE,
    CTE.BILLING_DX_DESC AS BILLING_DX_DESC,
    CTE.CANCER_TYPE AS CANCER_TYPE,
    CTE.TUMOR_SITE AS TUMOR_SITE,
    NULL AS CANCER_STAGE,
    CTE.PAT_ENC_CSN_ID AS PAT_ENC_CSN_ID,
    CTE.ENC_TYPE AS ENC_TYPE,
    CTE.ADT_PAT_CLASS AS ADT_PAT_CLASS,
    CTE.HOSP_ADMSN_TIME AS HOSP_ADMSN_TIME,
    CTE.HOSP_DISCH_TIME AS HOSP_DISCH_TIME,
    CTE.LOG_ID AS LOG_ID,
    CTE.SURGERY_DATE AS SURGERY_DATE,
    CTE.PANEL AS PANEL,
    CTE.OR_PROC_LINE AS OR_PROC_LINE,
    CTE.OR_PROC_ID AS OR_PROC_ID,
    CTE.PROC_NAME AS PROC_NAME,
    CTE.OR_PROC_BUCKET AS OR_PROC_BUCKET,
    CTE.OR_PROV_LINE AS OR_PROV_LINE,
    CTE.OR_PROV_ID AS OR_PROV_ID,
    CTE.PROV_NAME AS PROV_NAME,
    CTE.PROV_TYPE AS PROV_TYPE,
    CTE.OR_PROV_ROLE AS OR_PROV_ROLE,
    CTE.SERVICE_C AS SERVICE_C,
    CTE.OR_PROV_SERVICE AS OR_PROV_SERVICE,
    CTE.BENEFIT_PLAN_ID AS BENEFIT_PLAN_ID,
    CTE.BENEFIT_PLAN_NAME AS BENEFIT_PLAN_NAME,
    CTE.LOC_ID AS LOC_ID,
    CTE.LOC_NAME AS LOC_NAME,
    CTE.LOC_TYPE AS LOC_TYPE,
    CTE.BIRTH_DATE AS BIRTH_DATE,
    CTE.AGE AS AGE,
    CTE.SEX AS SEX,
    CTE.ADDRESS AS ADDRESS,
    CTE.CITY AS CITY,
    CTE.STATE AS STATE,
    CTE.COUNTY AS COUNTY,
    CTE.INTRDSCPLNRY_TEAM AS INTRDSCPLNRY_TEAM,
    CTE.DAY_ZERO_DATE AS DAY_ZERO_DATE,
    CTE.CASE_NAME AS CASE_NAME,
    CTE.ROW_NUM AS ROW_NUM,
    CTE.CASE_REQUEST_ORDER_DATETIME AS CASE_REQUEST_ORDER_DATETIME,
    CTE.PROCEDURE_FINISHED_DTTM AS PROCEDURE_FINISHED_DTTM,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
     CTE
    
{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_CANCER_CENTER_PROCEDURE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        