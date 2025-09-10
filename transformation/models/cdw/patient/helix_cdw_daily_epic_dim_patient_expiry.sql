
--Model to load incremental data from DIM_PATIENT_EXPIRY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_PATIENT_EXPIRY',
    unique_key='PATIENT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_PATIENT'),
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

WITH DOD AS (
    SELECT PAT_ID, DEATH_DATE, B.NATIVE_PATIENT_ID as PATIENT_ID, 1 AS PRTY, B.LAST_MODIFIED_DATE
        FROM {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PATIENT') }} A
        INNER JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_PATIENT') }} B ON A.PAT_ID = B.NATIVE_PATIENT_ID
        WHERE DEATH_DATE IS NOT NULL
        AND  B.LAST_MODIFIED_DATE >= CURRENT_DATE - 7 
       
), 
CLASSS AS (
    SELECT DISTINCT A.PAT_ID,A.DEATH_DATE,   CASE WHEN C.ACCT_BASECLS_HA_C = 1 THEN 'MHS INPATIENT' -- COLUMN NOT THERE
                WHEN C.ACCT_BASECLS_HA_C = 3 THEN 'MHS EMERGENCY'
                WHEN C.ACCT_BASECLS_HA_C = 2 THEN 'MHS OUTPATIENT'
                END DIEDWHEREINHOUSE 
        FROM DOD A
        LEFT JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PAT_ENC') }} B 
            ON A.PAT_ID = B.PAT_ID
        LEFT JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_HSP_ACCOUNT') }} C  --use from fact_inpatient 
            ON B.PAT_ENC_CSN_ID = C.PRIM_ENC_CSN_ID
        WHERE A.DEATH_DATE = B.HOSP_DISCHRG_TIME

),

CALVARY AS (SELECT PATIENT_ID, DISCHARGE_DATE AS DEATH_DATE, 2 AS PRTY, 'CALVARY' AS DIEDWHEREINHOUSE, LAST_MODIFIED_DATE
    FROM (SELECT A.PATIENT_ID, (DISCHARGE_DATE::DATE || ' ' || SUBSTR(LPAD(DISCHARGE_TIME, 5, 0), 1, 2) || SUBSTR(LPAD (DISCHARGE_TIME, 5, 0), 3) || ':00')::TIMESTAMP(0) DISCHARGE_DATE, A.LAST_MODIFIED_DATE
                FROM {{ source('helix_analytics_de_proj_cdw', 'DIM_CALVARY_PATIENT') }} A LEFT JOIN  {{ this }} B
                ON A.PATIENT_ID = B.PATIENT_ID
                WHERE  A.DISCH_DISPOSITION IN ('EXPIRED', 'EXPIRED','EXP', 'EXP', 'EXPIRED IN HOUSE','20')
                AND B.DATE_OF_EXPIRY IS NULL
                AND A.LAST_MODIFIED_DATE >= CURRENT_DATE - 10
                
    ) A QUALIFY ROW_NUMBER() OVER(PARTITION BY PATIENT_ID ORDER BY DISCHARGE_DATE ASC) = 1),
    CAREPORT AS (SELECT A.PATIENT_ID, A.DISCHARGE_DATE AS DEATH_DATE, 3 AS PRTY, 'CAREPORT' AS DIEDWHEREINHOUSE, A.LAST_MODIFIED_DATE,
                      ROW_NUMBER() OVER (PARTITION BY A.PATIENT_ID ORDER BY  A.DISCHARGE_DATE ASC) AS SEQ 
                FROM {{ source('helix_analytics_de_proj_cdw', 'FACT_CAREPORT_ENCOUNTER') }} A LEFT JOIN {{this}} B
                ON A.PATIENT_ID = B.PATIENT_ID
                WHERE A.DISCHARGE_DISPOSITION IN ('EXPIRED', 'EXPIRED','EXP', 'EXP', 'EXPIRED IN HOUSE','20')
                AND B.DATE_OF_EXPIRY IS NULL
                AND A.LAST_MODIFIED_DATE >= CURRENT_DATE - 7
QUALIFY ROW_NUMBER () OVER (PARTITION BY A.PATIENT_ID ORDER BY DISCHARGE_DATE ASC) = 1
    ),
FNL AS (    
SELECT DISTINCT A.PATIENT_ID, A.DEATH_DATE, PRTY,  
         DIEDWHEREINHOUSE, A.LAST_MODIFIED_DATE
    FROM DOD A
    LEFT JOIN CLASSS B
        ON A.PAT_ID = B.PAT_ID
UNION 
SELECT DISTINCT CAST(PATIENT_ID AS VARCHAR), DEATH_DATE, PRTY, DIEDWHEREINHOUSE, LAST_MODIFIED_DATE
FROM CALVARY
UNION
SELECT DISTINCT CAST(PATIENT_ID AS VARCHAR), DEATH_DATE, PRTY, DIEDWHEREINHOUSE, LAST_MODIFIED_DATE
FROM CAREPORT)

        
SELECT 
    --(SELECT CASE WHEN MAX(PATIENT_EXPIRY_ID_SK)=NULL THEN 1 ELSE MAX(PATIENT_EXPIRY_ID_SK)+1 END AS PATIENT_EXPIRY_ID_SK FROM {{this}}) AS PATIENT_EXPIRY_ID_SK,

    FNL.PATIENT_ID AS PATIENT_ID,
    FNL.DEATH_DATE AS DATE_OF_EXPIRY,
    NULL AS CAUSE_OF_DEATH,
    NULL AS FACILITY_ID_OF_EXPIRY,
    NULL AS DOD_SSN,
    NULL AS DOD_SSN_LAST,
    NULL AS DOD_SSN_LAST_DOB,
    FNL.DIEDWHEREINHOUSE AS DIED_WHERE_IN_HOUSE,
    NULL AS DIED_WHERE_IN_HOUSE_ID,
    NULL AS DOD_IN_HOUSE_OR_SSN,
    NULL AS DOD_CERM_IN_HOUSE,
    'EPIC' AS DATA_SOURCE_NAME,
    FNL.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM FNL    

{% if is_incremental() %}
    WHERE FNL.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_PATIENT_EXPIRY.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY PATIENT_ID ORDER BY PRTY ASC) = 1

{% endif %}

        