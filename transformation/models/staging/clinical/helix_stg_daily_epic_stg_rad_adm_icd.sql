-- Model to load incremental data for STG_RAD_ADM_ICD
-- If materialized = 'table' it will be a full load; otherwise it runs incremental

{{ log("Task Name..... : "~model.original_file_path, info=True) }}
{{ log("Target table... : "~this, info=True) }}

{{
  config(
    materialized = 'incremental',
    alias        = 'STG_RAD_ADM_ICD',                  
    unique_key   = ['INPATIENT_ID','ICD_ID','DIAGNOSIS_TYPE_ID','ICD_POS'],                   
    pre_hook = [
      "{{ get_materialization() }}",
      "{{ update_pre_data_load_task_run_stats(
           source('helix_analytics_de_premier_proj_raw', 'RAW_RAD_ADM_ICD'),     
           this,
           var('batch_name'),
           model.original_file_path,
           var('where_clause_source_col_name')
      ) }}",
      "{{ set_query_tagging() }}",
      "TRUNCATE TABLE IF EXISTS {{ this }}"
    ],
    post_hook = [
      "{{ update_last_updated_timestamp(this, model.original_file_path) }}",
      "{{ update_post_data_load_task_run_stats(
           this,
           var('batch_name'),
           model.original_file_path,
           'COMPLETED',
           'NA',
           var('where_clause_source_col_name')
      ) }}"
    ]
  )
}}

SELECT
    RAW_RAD_ADM_ICD.INPATIENT_ID                   AS INPATIENT_ID, 
    RAW_RAD_ADM_ICD.MEDICAL_TYPE_CODE              AS MEDICAL_TYPE_CODE,
    RAW_RAD_ADM_ICD.ICD_VER_NUM                    AS ICD_VER_NUM,
    RAW_RAD_ADM_ICD.ICD_ID                         AS ICD_ID,
    RAW_RAD_ADM_ICD.ICD_POS                        AS ICD_POS,
    RAW_RAD_ADM_ICD.DIAGNOSIS_TYPE_ID              AS DIAGNOSIS_TYPE_ID,
    RAW_RAD_ADM_ICD.NATIVE_INPATIENT_ID            AS NATIVE_INPATIENT_ID,
    RAW_RAD_ADM_ICD.ICD_CODE                       AS ICD_CODE,
    RAW_RAD_ADM_ICD.NATIVE_ICD_ID                  AS NATIVE_ICD_ID,
    RAW_RAD_ADM_ICD.NATIVE_DIAGNOSIS_TYPEID        AS NATIVE_DIAGNOSIS_TYPEID,
    RAW_RAD_ADM_ICD.NATIVE_PRESENT_ON_ADMISSION_ID AS NATIVE_PRESENT_ON_ADMISSION_ID,
    TO_DATE(RAW_RAD_ADM_ICD.SOURCE_DATE,'YYYY-MM-DD') AS SOURCE_DATE,
    RAW_RAD_ADM_ICD.PRESENT_ON_ADMISSION_ID        AS PRESENT_ON_ADMISSION_ID,
    RAW_RAD_ADM_ICD.SEVERITY_OF_ILLNESS_ID         AS SEVERITY_OF_ILLNESS_ID,
    RAW_RAD_ADM_ICD.NATIVE_SEVERITY_OF_ILLNESS_ID  AS NATIVE_SEVERITY_OF_ILLNESS_ID,
    RAW_RAD_ADM_ICD.RISK_OF_MORTALITY_ID           AS RISK_OF_MORTALITY_ID,
    RAW_RAD_ADM_ICD.NATIVE_RISK_OF_MORTALITY_ID    AS NATIVE_RISK_OF_MORTALITY_ID,
    RAW_RAD_ADM_ICD.NATIVE_ACCT_NUM_ID             AS NATIVE_ACCT_NUM_ID,
    RAW_RAD_ADM_ICD.PROVIDER_ID                    AS PROVIDER_ID,
    TO_DATE(RAW_RAD_ADM_ICD.PROCEDURE_DATE,'YYYY-MM-DD') AS PROCEDURE_DATE,
    RAW_RAD_ADM_ICD.NATIVE_PROVIDER_ID             AS NATIVE_PROVIDER_ID,
    RAW_RAD_ADM_ICD.ANESTHESIA_ID                  AS ANESTHESIA_ID,
    RAW_RAD_ADM_ICD.NATIVE_ANESTHESIA_ID           AS NATIVE_ANESTHESIA_ID,
    RAW_RAD_ADM_ICD.TISSUE_ID                      AS TISSUE_ID,
    RAW_RAD_ADM_ICD.NATIVE_TISSUE_ID               AS NATIVE_TISSUE_ID,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

FROM    
    {{ source('helix_analytics_de_premier_proj_raw', 'RAW_RAD_ADM_ICD') }} RAW_RAD_ADM_ICD

{% if is_incremental() %}
    WHERE RAW_RAD_ADM_ICD.SOURCE_DATE > (
              SELECT COALESCE(MAX(SOURCE_DATE),'1900-01-01')
              FROM {{ this }}
          )
      AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
