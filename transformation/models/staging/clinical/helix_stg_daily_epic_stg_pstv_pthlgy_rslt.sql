
--Model to load incremental data from STG_CLARITY_PSTV_PTHLGY_RSLT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PSTV_PTHLGY_RSLT',
    unique_key='PSTV_PATHOLOGY_RESULT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_LAND_PSTV_PTHLGY_RSLT'),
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



WITH CTE AS (
    SELECT 
        LPPR.PATIENT_ID,
        LPPR.MRN,
        LPPR.PAT_SEX,
        LPPR.RSLT_VERIFIED_DATE,
        LPPR.COLLECTION_DATE,
        LPPR.SPECIMEN_PROTOCOL,
        LPPR.CASE_NAME,
        LPPR.CMPNNT_RSLT,
        LPPR.CMPNNT_VALUE,
        ROW_NUMBER() OVER (
            PARTITION BY LPPR.PATIENT_ID  
            ORDER BY  
                COALESCE(FPCC.PAT_CANCER_COHORT_ID_SK, 1), 
                COALESCE(FMPPR.PSTV_PATHOLOGY_RESULT_ID, 1), 
                LPPR.RSLT_VERIFIED_DATE
        ) AS Rank_By_Epic_Patient_Num,
        SPPR.PSTV_PATHOLOGY_RESULT_ID AS LKP_PSTV_PTHLGY_RSLT_ID,
        LPPR.PROVIDER_EPIC_ID,
        LPPR.PAYOR_EPIC_ID,
        LPPR.CASE_TYPE,
        LPPR.ORDER_DATETIME,
        XWLK.PROVIDERID,
        PYR.PAYOR_ID_SK as PAYORID,
        LPPR.PERFORMING_LAB,
        LPPR.ORDERING_DEPARTMENT,
        LPPR.SOURCE_TEST_REQUEST,
        LPPR.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE
    FROM  
        {{ ref("helix_stg_daily_epic_stg_clarity_land_pstv_pthlgy_rslt") }} LPPR
        
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT') }}   FPCC 
            ON FPCC.CASE_NAME = LPPR.CASE_NAME
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_POSITIVE_PATHOLOGY_RESULT') }}   FMPPR 
            ON FMPPR.CASE_NAME = LPPR.CASE_NAME
        LEFT JOIN {{this}} SPPR 
            ON SPPR.CASE_NAME = LPPR.CASE_NAME
        LEFT JOIN (
            SELECT 
                NATIVE_PROVIDER_ID as NATIVEPROVIDERID, 
                PROVIDER_ID as PROVIDERID, 
                MODIFIED_TIMESTAMP as UPDATEDATETIME, 
                RANK_UPDATEDATE
            FROM (
                SELECT 
                    DISTINCT NATIVE_PROVIDER_ID,
                    PROVIDER_ID,
                    MODIFIED_TIMESTAMP,
                    RANK() OVER (
                        PARTITION BY NATIVE_PROVIDER_ID 
                        ORDER BY MODIFIED_TIMESTAMP DESC
                    ) AS RANK_UPDATEDATE
                FROM {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }} DIM_EPIC_PROVIDERS 
                WHERE MODIFIED_TIMESTAMP IS NOT NULL
            )
            WHERE RANK_UPDATEDATE = 1
        ) XWLK 
            ON XWLK.NATIVEPROVIDERID = LPPR.PROVIDER_EPIC_ID
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PAYOR') }} PYR 
            ON PYR.PAYOR_ID_SK = LPPR.PAYOR_EPIC_ID

    WHERE
         FPCC.PAT_CANCER_COHORT_ID_SK IS NULL
        AND FMPPR.PSTV_PATHOLOGY_RESULT_ID IS NULL
)





        
SELECT 
    CTE.PATIENT_ID AS PATIENT_ID,
    COALESCE(
            (SELECT MAX(PSTV_PATHOLOGY_RESULT_ID) 
            FROM {{ source('helix_analytics_de_proj_stg','STG_CLARITY_PSTV_PTHLGY_RSLT')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY PATIENT_ID) AS PSTV_PATHOLOGY_RESULT_ID,
    CTE.MRN AS MRN,
    CTE.PAT_SEX AS PAT_SEX,
    CTE.RSLT_VERIFIED_DATE AS RSLT_VERIFIED_DATE,
    CTE.COLLECTION_DATE AS COLLECTION_DATE,
    CTE.SPECIMEN_PROTOCOL AS SPECIMEN_PROTOCOL,
    CTE.CASE_NAME AS CASE_NAME,
    CTE.CMPNNT_RSLT AS CMPNNT_RSLT,
    CTE.CMPNNT_VALUE AS CMPNNT_VALUE,
    CTE.Rank_By_Epic_Patient_Num AS PSTV_PTHLGY_RSLT_RANK,
    CTE.PROVIDER_EPIC_ID AS PROVIDER_EPIC_ID,
    CTE.PAYOR_EPIC_ID AS PAYOR_EPIC_ID,
    CTE.CASE_TYPE AS CASE_TYPE,
    CTE.ORDER_DATETIME AS ORDER_DATETIME,
    CTE.PROVIDERID AS PROVIDERID,
    CTE.PAYORID AS PAYORID,
    CTE.PERFORMING_LAB AS PERFORMING_LAB,
    CTE.ORDERING_DEPARTMENT AS ORDERING_DEPARTMENT,
    CTE.SOURCE_TEST_REQUEST AS SOURCE_TEST_REQUEST,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
     CTE
    

{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_PSTV_PTHLGY_RSLT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        