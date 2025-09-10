
--Model to load incremental data from FACT_PATIENT_CANCER_COHORT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_PATIENT_CANCER_COHORT',
    unique_key='PAT_CANCER_COHORT_ID_SK',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_CANCER_COHORT_TREATMENT_PROCESSED'), 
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

With CTE1 as (
    select 
        cohortId,
        calcLastTreatDate as V_calcLastTreatDate,
        inDOD as v_DOD,
        endDate as v_org_endDate,
        IFF(treatmenType=1,
            IFF(v_DOD IS NOT NULL OR DATEDIFF('day', V_calcLastTreatDate, CURRENT_TIMESTAMP) >90, 
                IFF(v_DOD IS NOT NULL AND V_calcLastTreatDate=TO_DATE('2100-12-31','YYYY-MM-DD'), v_DOD,V_calcLastTreatDate),
                v_org_endDate),
            null) as END_DATE,
        IFF(treatmenType=1,
            IFF(v_DOD IS NOT NULL OR DATEDIFF('day', V_calcLastTreatDate, CURRENT_TIMESTAMP)>90,  'N','Y'),
        NULL) as ACTIVE_CANCER_FLAG
    from 
        {{ source('helix_analytics_de_proj_stg','STG_CLARITY_CANCER_COHORT_TREATMENT_PROCESSED') }} 
)

SELECT 
    
    CAST(STG_CLARITY_CANCER_COHORT_TREATMENT_PROCESSED.calcFirstTreatDate AS TIMESTAMP) AS FIRST_TREATMENT_DATE,
    CAST(STG_CLARITY_CANCER_COHORT_TREATMENT_PROCESSED.calcLastTreatDate AS TIMESTAMP) AS LAST_TREATMENT_DATE,
    IFF(STG_CLARITY_CANCER_COHORT_TREATMENT_PROCESSED.calcFirstTreatTypeKey != -1, 'N', 'Y') AS FIRST_TREATMENT_TYPE_ID,
    calcLastTreatTypeKey as LAST_TREATMENT_TYPE_ID,
    CTE1.END_DATE,
    CTE1.ACTIVE_CANCER_FLAG,
    DATEDIFF(DAY, FACT_PATIENT_CANCER_COHORT_ref.DAY_ZERO_DATE, FIRST_TREATMENT_DATE) AS DAYS_TO_FIRST_TREATMENT_DATE,

    DATEDIFF(DAY, FACT_PATIENT_CANCER_COHORT_ref.DAY_ZERO_DATE, LAST_TREATMENT_DATE) AS DAYS_TO_LAST_TREATMENT_DATE,

    DATEDIFF(DAY, FIRST_TREATMENT_DATE, LAST_TREATMENT_DATE) AS DAYS_LAST_TREATMENT_FIRST_TREATMENT_DATE,

    DATEDIFF(DAY, LAST_TREATMENT_DATE, CURRENT_TIMESTAMP()) AS DAYS_SYS_DATE_LAST_TREATMENT_DATE,

    -- Rest columns will be loaded as it was 
    FACT_PATIENT_CANCER_COHORT_ref.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID_SK,
    FACT_PATIENT_CANCER_COHORT_ref.PATIENT_ID as PATIENT_ID,
    FACT_PATIENT_CANCER_COHORT_ref.DAY_ZERO_DATE as DAY_ZERO_DATE,
    FACT_PATIENT_CANCER_COHORT_ref.COMPONENT_RESULT_TYPE_ID as COMPONENT_RESULT_TYPE_ID,
    FACT_PATIENT_CANCER_COHORT_ref.SPECIMEN_PROTOCOL as SPECIMEN_PROTOCOL,
    FACT_PATIENT_CANCER_COHORT_ref.CASE_NAME as CASE_NAME,
    FACT_PATIENT_CANCER_COHORT_ref.CANCER_INTERDISCIPLINARY_TEAM_ID as CANCER_INTERDISCIPLINARY_TEAM_ID,
    FACT_PATIENT_CANCER_COHORT_ref.CANCER_OCCURRENCE_TYPE_ID as CANCER_OCCURRENCE_TYPE_ID,
    FACT_PATIENT_CANCER_COHORT_ref.OVERLAPPING_CANCER_FLAG as OVERLAPPING_CANCER_FLAG,
    FACT_PATIENT_CANCER_COHORT_ref.NO_TREATMENT_FLAG as NO_TREATMENT_FLAG,
    FACT_PATIENT_CANCER_COHORT_ref.LOST_PATIENT_FLAG as LOST_PATIENT_FLAG,
    FACT_PATIENT_CANCER_COHORT_ref.PSTV_PATHOLOGY_RESULT_ID as PSTV_PATHOLOGY_RESULT_ID,
    FACT_PATIENT_CANCER_COHORT_ref.SURGERY_COUNT as SURGERY_COUNT,
    FACT_PATIENT_CANCER_COHORT_ref.PATH_ORDER_PAYOR_ID as PATH_ORDER_PAYOR_ID,
    FACT_PATIENT_CANCER_COHORT_ref.PATH_ORDER_AUTH_PROVIDER_ID as PATH_ORDER_AUTH_PROVIDER_ID,
    FACT_PATIENT_CANCER_COHORT_ref.FIRST_TX_PAYOR_ID as FIRST_TX_PAYOR_ID,
    FACT_PATIENT_CANCER_COHORT_ref.PATIENT_ADDRESS_ID as PATIENT_ADDRESS_ID,
    FACT_PATIENT_CANCER_COHORT_ref.CASE_TYPE as CASE_TYPE,
    FACT_PATIENT_CANCER_COHORT_ref.ORDER_DATETIME as ORDER_DATETIME,
    FACT_PATIENT_CANCER_COHORT_ref.COLLECTION_DATE as COLLECTION_DATE,
    FACT_PATIENT_CANCER_COHORT_ref.PERFORMING_LAB as PERFORMING_LAB,
    FACT_PATIENT_CANCER_COHORT_ref.ORDERING_DEPARTMENT as ORDERING_DEPARTMENT,
    FACT_PATIENT_CANCER_COHORT_ref.SOURCE_TEST_REQUEST as SOURCE_TEST_REQUEST,


        
    'EPIC' as  DATA_SOURCE_NAME,
    FACT_PATIENT_CANCER_COHORT_ref.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
	{{ source('helix_analytics_de_proj_stg','STG_CLARITY_CANCER_COHORT_TREATMENT_PROCESSED') }} STG_CLARITY_CANCER_COHORT_TREATMENT_PROCESSED 
    LEFT JOIN CTE1
    ON STG_CLARITY_CANCER_COHORT_TREATMENT_PROCESSED.cohortId = CTE1.cohortId
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT_TEAM_ASSIGNMENT') }}  FACT_PATIENT_CANCER_COHORT_ref
	ON STG_CLARITY_CANCER_COHORT_TREATMENT_PROCESSED.cohortId = FACT_PATIENT_CANCER_COHORT_ref.PAT_CANCER_COHORT_ID_SK
WHERE    
    FACT_PATIENT_CANCER_COHORT_ref.ACTIVE_CANCER_FLAG='Y'	

{% if is_incremental() %}
    AND FACT_PATIENT_CANCER_COHORT_ref.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_PATIENT_CANCER_COHORT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        

        