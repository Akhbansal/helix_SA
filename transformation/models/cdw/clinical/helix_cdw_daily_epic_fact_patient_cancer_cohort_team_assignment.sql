
--Model to load incremental data from FACT_PATIENT_CANCER_COHORT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_PATIENT_CANCER_COHORT_TEAM_ASSIGNMENT',
    unique_key='PAT_CANCER_COHORT_ID_SK',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_TEAM_ASSIGNED_PTHLGY_RSLT'), 
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","{{ set_query_tagging() }}",
    "
    UPDATE  {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT_PRE') }} as PRE
    SET
        CANCER_INTERDISCIPLINARY_TEAM_ID = src.CANCER_INTRDSCPLNRY_TEAM_KEY
    FROM {{ ref('helix_stg_daily_epic_stg_team_assigned_pthlgy_rslt') }} src
    WHERE src.PRMRY_KEY = PRE.PAT_CANCER_COHORT_ID_SK
    AND src.REPORT_TAB=1 AND src.PROCESS_FLAG='N'"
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
    )}}",
    "UPDATE {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT_TEAM_ASSIGNMENT') }} as TEAM_ASSIGNMENT 
    SET
        CANCER_INTERDISCIPLINARY_TEAM_ID = STG_LAND_TEAM_ASSIGNMNT_CRRCTN.NEW_INTRDSCPLNRY_TEAM_KEY,
        CANCER_OCCURRENCE_TYPE_ID = STG_LAND_TEAM_ASSIGNMNT_CRRCTN.NEW_CANCER_OCCRRNC_TYPE_KEY
    FROM {{ ref('helix_stg_daily_epic_stg_land_team_assignmnt_crrctn') }} STG_LAND_TEAM_ASSIGNMNT_CRRCTN
    WHERE TEAM_ASSIGNMENT.PAT_CANCER_COHORT_ID_SK = STG_LAND_TEAM_ASSIGNMNT_CRRCTN.PAT_CANCER_COHORT_KEY"
    ]
)}}

WITH FACT_ONE AS (
    SELECT PAT.MRN,MAX( XFPCC.ACTIVE_CANCER_FLAG) AS ACTIVE_FLAG, MAX(PAT_CANCER_COHORT_ID_SK) PAT_CANCER_COHORT_KEY
    FROM {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT') }} XFPCC 
    JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT') }} PAT ON PAT.PATIENT_ID_SK=XFPCC.PATIENT_ID
    WHERE XFPCC.ACTIVE_CANCER_FLAG='Y'
    GROUP BY PAT.MRN
),
CTE as (
    SELECT 
        STAPPR.TEAM_ASSIGNED_PTHLGY_RSLT_ID,
        STAPPR.REPORT_TAB,
        STAPPR.PRMRY_KEY,
        STAPPR.MRN,
        STAPPR.PAT_SEX,
        STAPPR.RSLT_VERIFIED_DATE,
        STAPPR.CLLCTN_DATE,
        STAPPR.CMPNNT_RSLT_TYPE_DESC,
        STAPPR.SPCMN_PRTCL,
        STAPPR.CASE_NAME,
        STAPPR.CANCER_INTRDSCPLNRY_TEAM_KEY,
        STAPPR.CANCER_OCCRRNC_TYPE_KEY,
        STAPPR.OVRLPPNG_CANCER_FLAG,
        STAPPR.RSLT_IGNORE_FLAG,
        STAPPR.FILE_DATE,
        FPCC.PAT_CANCER_COHORT_ID_SK AS PATH_ORDER_PAYOR_KEY,
        FMPP.PSTV_PATHOLOGY_RESULT_ID AS LKP_PSTV_PTHLGY_RSLT_KEY,
        FO.PAT_CANCER_COHORT_KEY AS OL_PAT_CANCER_COHORT_KEY,
        FMPP.PATH_ORDER_PAYOR_ID,
        FMPP.PATH_ORDER_AUTH_PROVIDER_ID as PATH_ORDER_AUTH_PROV_KEY,
        FPCC.LAST_MODIFIED_DATE
    FROM {{ source('helix_analytics_de_proj_stg','STG_CLARITY_TEAM_ASSIGNED_PTHLGY_RSLT')}}  STAPPR
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT_PRE') }} FPCC 
        ON STAPPR.CASE_NAME = FPCC.CASE_NAME
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_POSITIVE_PATHOLOGY_RESULT') }} FMPP 
        ON STAPPR.CASE_NAME = FMPP.CASE_NAME
    LEFT JOIN FACT_ONE FO 
        ON FO.MRN = STAPPR.MRN
    WHERE 
        STAPPR.REPORT_TAB = 2
        AND STAPPR.PROCESS_FLAG = 'N'
)

-------------------------------main query starts here----------------------------
-- flow_1 is added in prehoot 
-- below is flow_2
    SELECT 
        DIM_PATIENT.PATIENT_ID_SK AS PATIENT_ID,
        COALESCE(
                (SELECT MAX(PAT_CANCER_COHORT_ID_SK) 
                FROM {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT_PRE')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY PATIENT_ID) AS PAT_CANCER_COHORT_ID_SK,--
        -- NULL AS PAT_CANCER_COHORT_ID_SK,
        CTE.RSLT_VERIFIED_DATE AS DAY_ZERO_DATE,
        NULL AS COMPONENT_RESULT_TYPE_ID,
        CTE.SPCMN_PRTCL AS SPECIMEN_PROTOCOL,
        CTE.CASE_NAME AS CASE_NAME,
        CTE.CANCER_INTRDSCPLNRY_TEAM_KEY AS CANCER_INTERDISCIPLINARY_TEAM_ID,
        CTE.CANCER_OCCRRNC_TYPE_KEY AS CANCER_OCCURRENCE_TYPE_ID,
        CTE.RSLT_VERIFIED_DATE AS FIRST_TREATMENT_DATE,
        NULL AS FIRST_TREATMENT_TYPE_ID,
        CTE.RSLT_VERIFIED_DATE AS LAST_TREATMENT_DATE,
        NULL AS LAST_TREATMENT_TYPE_ID,
        TO_DATE('2100-12-31', 'YYYY-MM-DD') AS END_DATE,
        'Y' AS ACTIVE_CANCER_FLAG,
        CASE 
            WHEN OL_PAT_CANCER_COHORT_KEY IS NOT NULL THEN 'Y'
            ELSE 'N'
        END AS OVERLAPPING_CANCER_FLAG,
        NULL AS NO_TREATMENT_FLAG,
        NULL AS LOST_PATIENT_FLAG,
        NULL AS DAYS_TO_FIRST_TREATMENT_DATE,
        NULL AS DAYS_TO_LAST_TREATMENT_DATE,
        NULL AS DAYS_LAST_TREATMENT_FIRST_TREATMENT_DATE,
        NULL AS DAYS_SYS_DATE_LAST_TREATMENT_DATE,
        NULL AS PSTV_PATHOLOGY_RESULT_ID,
        NULL AS SURGERY_COUNT,
        CTE.PATH_ORDER_PAYOR_KEY AS PATH_ORDER_PAYOR_ID,
        NULL as  PATIENT_ADDRESS_ID,
        CTE.PATH_ORDER_AUTH_PROV_KEY AS PATH_ORDER_AUTH_PROVIDER_ID,
        NULL AS FIRST_TX_PAYOR_ID,
        NULL AS CASE_TYPE,
        NULL AS ORDER_DATETIME,
        NULL AS COLLECTION_DATE,
        NULL AS PERFORMING_LAB,
        NULL AS ORDERING_DEPARTMENT,
        NULL AS SOURCE_TEST_REQUEST,
        'EPIC' as DATA_SOURCE_NAME,
        CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
        {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
        
    FROM
        CTE
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT') }} DIM_PATIENT 
        ON DIM_PATIENT.MRN = CTE.MRN

-- flow_3 is added in post hook

{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_PATIENT_CANCER_COHORT_TEAM_ASSIGNMENT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        