
--Model to load incremental data from FACT_PATIENT_CANCER_COHORT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_PATIENT_CANCER_COHORT_PRE',
    unique_key='PAT_CANCER_COHORT_ID_SK',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_PSTV_PTHLGY_RSLT'), 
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

WITH FACT_ONE AS (
    SELECT PAT.MRN,MAX( XFPCC.ACTIVE_CANCER_FLAG) AS ACTIVE_FLAG, MAX(PAT_CANCER_COHORT_ID_SK) PAT_CANCER_COHORT_KEY
    FROM {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT') }} XFPCC 
    JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT') }} PAT ON PAT.PATIENT_ID_SK=XFPCC.PATIENT_ID
    WHERE XFPCC.ACTIVE_CANCER_FLAG='Y'
    GROUP BY PAT.MRN
)

SELECT 
    DIM_PATIENT.PATIENT_ID_SK AS PATIENT_ID,
    COALESCE(
            (SELECT MAX(PAT_CANCER_COHORT_ID_SK) 
            FROM {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY DIM_PATIENT_ADDRESS.PATIENT_ID) AS PAT_CANCER_COHORT_ID_SK,-----------------------
    STG_PSTV_PTHLGY_RSLT.RSLT_VERIFIED_DATE AS DAY_ZERO_DATE,
    -- IIF(CMPNNT_VALUE=$$SurgPath,$$Comp_Rslt_Type_Key_SurgPath, $$Comp_Rslt_Type_Key_Cyt) Prod value - IIF(CMPNNT_VALUE=69,1, 2) AS COMPONENT_RESULT_TYPE_ID,-- todo incomplete condition 
    NULL as COMPONENT_RESULT_TYPE_ID,
    STG_PSTV_PTHLGY_RSLT.SPECIMEN_PROTOCOL AS SPECIMEN_PROTOCOL,
    STG_PSTV_PTHLGY_RSLT.CASE_NAME AS CASE_NAME,
    {{ var('fact_patient_cancer_cohort')['Unassigned'] }} AS CANCER_INTERDISCIPLINARY_TEAM_ID,
    -1 AS CANCER_OCCURRENCE_TYPE_ID,
    STG_PSTV_PTHLGY_RSLT.RSLT_VERIFIED_DATE AS FIRST_TREATMENT_DATE,
    {{ var('fact_patient_cancer_cohort')['DefaultTreatmentType'] }} AS FIRST_TREATMENT_TYPE_ID,
    STG_PSTV_PTHLGY_RSLT.RSLT_VERIFIED_DATE AS LAST_TREATMENT_DATE,
    {{ var('fact_patient_cancer_cohort')['DefaultTreatmentType'] }} AS LAST_TREATMENT_TYPE_ID,
    TO_DATE('2100-12-31', 'YYYY-MM-DD') AS END_DATE,
    'Y' AS ACTIVE_CANCER_FLAG,
    'N' AS OVERLAPPING_CANCER_FLAG,
    NULL AS NO_TREATMENT_FLAG,
    'N' AS LOST_PATIENT_FLAG,
    NULL AS DAYS_TO_FIRST_TREATMENT_DATE,
    NULL AS DAYS_TO_LAST_TREATMENT_DATE,
    NULL AS DAYS_LAST_TREATMENT_FIRST_TREATMENT_DATE,
    NULL AS DAYS_SYS_DATE_LAST_TREATMENT_DATE,
    STG_PSTV_PTHLGY_RSLT.PSTV_PATHOLOGY_RESULT_ID AS PSTV_PATHOLOGY_RESULT_ID,
    NULL AS SURGERY_COUNT,
    DIM_PAYOR.PAYOR_ID_SK AS PATH_ORDER_PAYOR_ID,
    DIM_EPIC_PROVIDERS.PROVIDER_ID AS PATH_ORDER_AUTH_PROVIDER_ID,
    NULL AS FIRST_TX_PAYOR_ID,
    
    NVL(DIM_PATIENT_ADDRESS.ADDRESS_ID_SK, 0) AS PATIENT_ADDRESS_ID,
    STG_PSTV_PTHLGY_RSLT.CASE_TYPE AS CASE_TYPE,
    STG_PSTV_PTHLGY_RSLT.ORDER_DATETIME AS ORDER_DATETIME,
    STG_PSTV_PTHLGY_RSLT.COLLECTION_DATE AS COLLECTION_DATE,
    STG_PSTV_PTHLGY_RSLT.PERFORMING_LAB AS PERFORMING_LAB,
    STG_PSTV_PTHLGY_RSLT.ORDERING_DEPARTMENT AS ORDERING_DEPARTMENT,
    STG_PSTV_PTHLGY_RSLT.SOURCE_TEST_REQUEST AS SOURCE_TEST_REQUEST,
    STG_PSTV_PTHLGY_RSLT.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    'EPIC' as DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref("helix_stg_daily_epic_stg_pstv_pthlgy_rslt") }} STG_PSTV_PTHLGY_RSLT

    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT') }} DIM_PATIENT 
	ON DIM_PATIENT.MRN = STG_PSTV_PTHLGY_RSLT.MRN

    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PAYOR') }} DIM_PAYOR 
	ON DIM_PAYOR.PAYOR_ID_SK = STG_PSTV_PTHLGY_RSLT.PAYOR_EPIC_ID

    LEFT JOIN  {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }}  DIM_EPIC_PROVIDERS 
	ON DIM_EPIC_PROVIDERS.NATIVE_PROVIDER_ID = STG_PSTV_PTHLGY_RSLT.PROVIDER_EPIC_ID
	
	LEFT JOIN  {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT_ADDRESS') }} DIM_PATIENT_ADDRESS 
	ON DIM_PATIENT_ADDRESS.PATIENT_ID = DIM_PATIENT.PATIENT_ID_SK AND DIM_PATIENT_ADDRESS.IS_VALID_ADDRESS='Y' AND DIM_PATIENT_ADDRESS.IS_ACTIVE='Y'

    LEFT OUTER JOIN FACT_ONE FO -- this is coming from filter clause
    ON  FO.MRN= STG_PSTV_PTHLGY_RSLT.MRN

WHERE 
    STG_PSTV_PTHLGY_RSLT.PSTV_PTHLGY_RSLT_RANK=1 
    AND COALESCE(FO.ACTIVE_FLAG, 'N') = 'N'
	

{% if is_incremental() %}
    AND STG_PSTV_PTHLGY_RSLT.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_PATIENT_CANCER_COHORT_PRE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        