
--Model to load incremental data from FACT_CANCER_POSITIVE_PATHOLOGY_RESULT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_CANCER_POSITIVE_PATHOLOGY_RESULT',
    unique_key='PSTV_PATHOLOGY_RESULT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_PSTV_PTHLGY_RSLT'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}"],
    post_hook=[
    "{{ update_last_updated_timestamp(this,model.original_file_path) }}",
    "{{update_post_data_load_task_run_stats(
        this,
        var('batch_name'),
        model.original_file_path,
        'COMPLETED',
        'NA',
        var('where_clause_source_col_name'),
    )}}", "update {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PSTV_PTHLGY_RSLT')}} set PROCESS_FLAG='Y' where PROCESS_FLAG='N'"
    ]
)}}

WITH FACT_ONE as 
(SELECT PAT.MRN,MAX( xFPCC.ACTIVE_CANCER_FLAG) AS ACTIVE_FLAG
FROM {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} xFPCC 
JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} PAT ON PAT.NATIVE_PATIENT_ID=CAST(xFPCC.PATIENT_ID as varchar)
WHERE xFPCC.ACTIVE_CANCER_FLAG='Y'
GROUP BY PAT.MRN
),
CTE AS (
SELECT
SPPR.PSTV_PATHOLOGY_RESULT_ID
,   SPPR.PATIENT_ID
,   SPPR.MRN
,   SPPR.PAT_SEX
,   SPPR.RSLT_VERIFIED_DATE
,   SPPR.COLLECTION_DATE
,   SPPR.SPECIMEN_PROTOCOL
,   SPPR.CASE_NAME
,   SPPR.CMPNNT_RSLT
,   SPPR.CMPNNT_VALUE
,   SPPR.PSTV_PTHLGY_RSLT_RANK
,   FPCC.PAT_CANCER_COHORT_ID_SK AS LKP_PAT_CANCER_COHORT_KEY
--,   FPCC.EDW_UPDATE_KEY AS LKP_FPCC_EDW_UPDATE_KEY
,   FMPP.PSTV_PATHOLOGY_RESULT_ID AS LKP_PSTV_PTHLGY_RSLT_KEY
--,   FMPP.EDW_UPDATE_KEY AS LKP_FMPP_EDW_UPDATE_KEY
,   FACT_ONE.ACTIVE_FLAG
,   SPPR.PROVIDER_EPIC_ID
,   SPPR.PAYOR_EPIC_ID
,   SPPR.CASE_TYPE
,SPPR.ORDER_DATETIME
,SPPR.PERFORMING_LAB
,SPPR.ORDERING_DEPARTMENT
,SPPR.SOURCE_TEST_REQUEST
,SPPR.COMPONENT_RESULT_TYPE_ID
,CASE WHEN SPPR.PSTV_PTHLGY_RSLT_RANK != 1 OR (SPPR.PSTV_PTHLGY_RSLT_RANK = 1 AND FACT_ONE.ACTIVE_FLAG = 'Y') THEN 1 ELSE 0 END AS insert_flag,
CASE WHEN SPPR.PSTV_PTHLGY_RSLT_RANK != 1 AND FMPP.PSTV_PATHOLOGY_RESULT_ID IS NOT NULL THEN 1 ELSE 0 END AS update_flag
FROM 
{{ ref('helix_stg_daily_epic_stg_pstv_pthlgy_rslt') }} SPPR
LEFT OUTER JOIN {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} FPCC ON  SPPR.CASE_NAME=FPCC.CASE_NAME
LEFT OUTER JOIN {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_POSITIVE_PATHOLOGY_RESULT')}} FMPP ON SPPR.CASE_NAME=FMPP.CASE_NAME
LEFT OUTER JOIN FACT_ONE ON  FACT_ONE.MRN=SPPR.MRN
WHERE SPPR.PROCESS_FLAG='N'
)
        
SELECT 
    CTE.PSTV_PATHOLOGY_RESULT_ID AS PSTV_PATHOLOGY_RESULT_ID,
    STG_PATIENTS.PAT_ID AS PATIENT_ID,
    CTE.RSLT_VERIFIED_DATE AS RSLT_VERIFIED_DATE,
    CTE.COLLECTION_DATE AS COLLECTION_DATE,
    CTE.COMPONENT_RESULT_TYPE_ID AS COMPONENT_RESULT_TYPE_ID,
    CTE.SPECIMEN_PROTOCOL AS SPECIMEN_PROTOCOL,
    CTE.CASE_NAME AS CASE_NAME,
    DIM_PAYOR.NATIVE_PAYOR_ID AS PATH_ORDER_PAYOR_ID, --PAYORID NOT THERE
    DIM_EPIC_PROVIDERS.NATIVE_PROVIDER_ID AS PATH_ORDER_AUTH_PROVIDER_ID,
    NULL  AS PATH_ORDER_AUTH_PROVIDER_ID,
    CTE.PERFORMING_LAB AS PERFORMING_LAB,
    CTE.ORDERING_DEPARTMENT AS ORDERING_DEPARTMENT,
    CTE.SOURCE_TEST_REQUEST AS SOURCE_TEST_REQUEST,
    CTE.CASE_TYPE AS CASE_TYPE,
    CTE.ORDER_DATETIME AS ORDER_DATETIME,
    'Y' AS PROCESS_FLAG,
    CTE.PROVIDER_EPIC_ID,
    CTE.PAYOR_EPIC_ID,
    CTE.PATIENT_ID as PATIENT_EPIC_ID,
    CTE.MRN,
    CTE.PAT_SEX as PATIENT_SEX,
    CTE.CMPNNT_VALUE as COMPONENT_VALUE ,
    CTE.CMPNNT_RSLT as COMPONENT_RESULT,
    CTE.PSTV_PTHLGY_RSLT_RANK as POSITIVE_PATHOLOGY_RESULT_RANK,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE
    LEFT JOIN {{ source('helix_analytics_de_proj_stg','STG_MERGEMRN') }} MERGEMRN
	ON MERGEMRN.OLDMRN =CTE.MRN -- MODEL TO BE BUILT, CREATE TABLE (STG_MERGEMRN)
    LEFT JOIN {{ source('helix_analytics_de_proj_stg','STG_CLARITY_PATIENT')}} STG_PATIENTS
    ON STG_PATIENTS.PAT_MRN_ID = LTRIM(RTRIM(COALESCE(NULLIF(MERGEMRN.NEWMRN, NULL), CTE.MRN)))
	LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PAYOR') }} DIM_PAYOR 
	ON DIM_PAYOR.NATIVE_PAYOR_ID = CTE.PAYOR_EPIC_ID
	LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }} DIM_EPIC_PROVIDERS 
	ON DIM_EPIC_PROVIDERS.NATIVE_PROVIDER_ID = CAST(CTE.PAYOR_EPIC_ID as varchar)
WHERE
    insert_flag = 1 AND CTE.LKP_PSTV_PTHLGY_RSLT_KEY IS NULL
    OR update_flag = 1 AND CTE.LKP_PSTV_PTHLGY_RSLT_KEY IS NOT NULL
{% if is_incremental() %}
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        