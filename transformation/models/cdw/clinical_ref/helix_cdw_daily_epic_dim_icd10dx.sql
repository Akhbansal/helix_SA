 
--Model to load incremental data from DIM_ICD10DX
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='DIM_ICD10DX',
    unique_key='NATIVE_ICD10DX_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_EDG'),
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
 
WITH cte AS (
    SELECT * FROM (
        SELECT x.*, row_number() OVER (PARTITION BY REF_BILL_CODE ORDER BY prty) as rn
        FROM
        (
            SELECT REF_BILL_CODE, 
            DIAGNOSIS_CODE_START_RANGE,
            DIAGNOSIS_CATEGORY_ID,
            CASE WHEN DIAGNOSIS_CODE_START_RANGE IN ('D3A','C7A','C7B') THEN 1 
            ELSE 2 END prty 
             FROM  {{ ref('helix_stg_daily_epic_stg_clarity_edg') }}
             INNER JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_DIAGNOSIS_CATEGORY') }} b
            WHERE substr(REF_BILL_CODE, 1,3) BETWEEN DIAGNOSIS_CODE_START_RANGE AND  
            DIAGNOSIS_CODE_END_RANGE
            AND DIAGNOSIS_CODE_TYPE = 'ICD-10-CM'
            ) x) y
        WHERE y.rn = 1
)      
       
SELECT
    COALESCE(
            (SELECT MAX(ICD10DX_ID) 
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_ICD10DX')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY INTERNAL_ID) AS ICD10DX_ID, 
    CTE.DIAGNOSIS_CATEGORY_ID AS DIAGNOSIS_CATEGORY_ID,
    NULL AS INACTIVE,
    STG_CLARITY_EDG.DX_NAME AS ICD10DX_DESCRIPTION,
    STG_CLARITY_EDG.ref_bill_code AS ICD10DX_CODE_DECIMAL,
    STG_CLARITY_EDG.ref_bill_code AS ICD10DX_CODE,
    STG_CLARITY_EDG.DX_ID AS NATIVE_ICD10DX_ID,
    STG_CLARITY_EDG.DX_ID AS ICD_DIAGNOSIS_CODE,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_EDG.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
   
FROM
    {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_EDG') }} STG_CLARITY_EDG
    JOIN CTE
    ON CTE.REF_BILL_CODE = STG_CLARITY_EDG.REF_BILL_CODE
   LEFT JOIN
   {{ ref('helix_stg_daily_epic_stg_clarity_zc_edg_code_set')}} STG_CLARITY_ZC_EDG_CODE_SET
   ON STG_CLARITY_EDG.REF_BILL_CODE_SET_C = STG_CLARITY_ZC_EDG_CODE_SET.EDG_CODE_SET_C
    AND STG_CLARITY_ZC_EDG_CODE_SET.NAME = 'ICD-10-CM'
    AND CTE.DIAGNOSIS_CODE_START_RANGE NOT IN ( 'D3A', 'C7A','C7B')
   
 
{% if is_incremental() %}
    WHERE STG_CLARITY_EDG.LAST_MODIFIED_DATE > (select 
    COALESCE(max(DIM_ICD10DX.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
 
       
 