
--Model to load incremental data from RPT_PRE_AR_CHARGE_SNAPSHOT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='RPT_PRE_AR_CHARGE_SNAPSHOT',
    unique_key = '',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw','FACT_PRE_AR_CHARGE'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}","TRUNCATE TABLE {{ this }}"],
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

WITH CTE_CHARGE_LINE_CNT AS (
    SELECT 
        NATIVE_TAR_ID, 
        COUNT(CHARGE_LINE) AS CHG_LINE_CNT
    FROM {{source('helix_analytics_de_proj_cdw','FACT_PRE_AR_CHARGE')}}
    GROUP BY NATIVE_TAR_ID
)
,final as (
SELECT 
    TRIM(CHG.PATIENT_ID) AS PATIENT_ID,
    TRIM(CHG.NATIVE_TAR_ID) AS NATIVE_TAR_ID,
   DATEADD(DAY, -1, CURRENT_DATE()) AS SNAPSHOT_DATE,
    CHG.SERVICE_DATE,
   
    ACT.ACTIVITY_DATE AS VIOLATE_DATE,
   ACT.ACTIVITY_EXIT_DATE AS RESOLVE_DATE,
    CNT.CHG_LINE_CNT AS CHARGE_LINE_COUNT,
    
    TRIM(SESS.DEPARTMENT_ID) AS DEPARTMENT_ID,
 
    TRIM(CHG.BILL_AREA_ID) AS BILL_AREA_ID,
    TRIM(CHG.BILL_PROVIDER_ID) AS PROVIDER_ID,
    TRIM(CHG.COVERAGE_ID) AS COVERAGE_ID,
    TRIM(CHG.QUANTITY) AS QUANTITY,
    CHG.AMOUNT,
    
    TRIM(LKP.PROCEDURE_CODE) AS CPT_CODE,
    TRIM(CHG.NATIVE_UCL_ID) AS NATIVE_UCL_ID,
    
    TRIM(DIM_DIAG.ICD_CODE) AS DIAGNOSIS_CODE,
    COALESCE(DIM_DIAG.DIAGNOSIS_DESCRIPTION, 'BLANK') AS DIAGNOSIS_DESCRIPTION,
    
    COALESCE(CAST(SESS.POS_TYPE_CODE AS VARCHAR(50)), 'BLANK') AS PLACE_OF_SERVICE_CODE,
    COALESCE(SESS.POS_TYPE_DESCRIPTION, 'BLANK') AS PLACE_OF_SERVICE_DESCRIPTION,
    
    TRIM(ACT.NATIVE_USER_ID) AS NATIVE_USER_ID,
    
    CASE 
        WHEN ACT.NATIVE_USER_ID IS NULL THEN -1
        WHEN ACT.NATIVE_USER_ID IS NOT NULL AND CHG.NATIVE_TAR_ID IS NULL THEN 0
        ELSE ACT.USER_ID 
    END AS USER_ID,
    
    TRIM(CHG.NATIVE_PROC_ID) AS NATIVE_PROCEDURE_ID,
    TRIM(CHG.PATIENT_ENCOUNTER_CSN) AS CSN,
    TRIM(ACT.RULE_KEY) AS RULE_ID,
    
    COALESCE(CHG.CHARGE_SOURCE_DESCRIPTION, 'BLANK') AS CHARGE_SOURCE_DESCRIPTION,
    TRIM(CHG.NATIVE_SOURCE_ID) AS NATIVE_SOURCE_ID,
    1 AS CHARGE_COUNT,
    TRIM(ACT.WORKQUEUE_ID) AS WORKQUEUE_ID

FROM {{source('helix_analytics_de_proj_cdw','FACT_PRE_AR_CHARGE')}} CHG
INNER JOIN CTE_CHARGE_LINE_CNT CNT
    ON CHG.NATIVE_TAR_ID = CNT.NATIVE_TAR_ID

LEFT JOIN {{source('helix_analytics_de_proj_cdw','FACT_PRE_AR_CHARGE_ACTIVITY')}} ACT
    ON CHG.NATIVE_TAR_ID = ACT.NATIVE_TAR_ID

LEFT JOIN {{source('helix_analytics_de_proj_cdw','FACT_PRE_AR_SESSION')}} SESS
    ON CHG.NATIVE_TAR_ID = SESS.NATIVE_TAR_ID

LEFT JOIN {{source('helix_analytics_de_proj_cdw','DIM_PROCEDURE')}} LKP
    ON CHG.NATIVE_PROC_ID = LKP.NATIVE_PROCEDURE_ID

LEFT JOIN {{source('helix_analytics_de_proj_raw','RAW_CHG_REVIEW_DX')}} DIAG
    ON CHG.NATIVE_TAR_ID = DIAG.TAR_ID

LEFT JOIN {{source('helix_analytics_de_proj_cdw','DIM_DIAGNOSIS')}} DIM_DIAG
    ON DIM_DIAG.NATIVE_DIAGNOSIS_ID = DIAG.DX_ID
AND DIM_DIAG.NATIVE_DIAGNOSIS_ID NOT IN ('UNKNOWN','BLANK')


 WHERE ACT.ACTIVITY_EXIT_DATE IS NULL 
   AND ACT.ACTIVITY_CODE = 103 
--   AND COALESCE(CHG.ETL_DELETE_FLG, '0') <> '1'

GROUP BY 
    CHG.PATIENT_ID, CHG.NATIVE_TAR_ID, CHG.SERVICE_DATE,
    ACT.ACTIVITY_DATE, ACT.ACTIVITY_EXIT_DATE, CNT.CHG_LINE_CNT,
    SESS.DEPARTMENT_ID, ACT.WORKQUEUE_ID, CHG.BILL_AREA_ID, CHG.BILL_PROVIDER_ID,
    CHG.COVERAGE_ID, CHG.QUANTITY, CHG.AMOUNT, LKP.PROCEDURE_CODE,
    CHG.NATIVE_UCL_ID, DIM_DIAG.ICD_CODE, DIM_DIAG.DIAGNOSIS_DESCRIPTION,
    SESS.POS_TYPE_CODE, SESS.POS_TYPE_DESCRIPTION, ACT.NATIVE_USER_ID,
    ACT.USER_ID, CHG.NATIVE_PROC_ID, CHG.PATIENT_ENCOUNTER_CSN,
    ACT.RULE_KEY, CHG.CHARGE_SOURCE_DESCRIPTION, CHG.NATIVE_SOURCE_ID
) 
  select  
  COALESCE(
            (SELECT MAX(PRE_AR_CHARGE_SNAPSHOT_ID) 
            FROM {{source('helix_analytics_de_proj_cdw','RPT_PRE_AR_CHARGE_SNAPSHOT')}} ), 0
        ) + ROW_NUMBER() OVER (ORDER BY NATIVE_TAR_ID, CHARGE_LINE_COUNT) AS PRE_AR_CHARGE_SNAPSHOT_ID,
  *,
  {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }},
CURRENT_TIMESTAMP() AS LAST_MODIFIED_DATE,
'EPIC' AS DATA_SOURCE_NAME,
  from final

    {% if is_incremental() %}
WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
