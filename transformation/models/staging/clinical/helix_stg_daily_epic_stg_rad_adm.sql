-- Model to load incremental data for STG_RAD_ADM
-- If materialized = 'table' it will be a full load; otherwise it runs incremental

{{ log("Task Name..... : "~model.original_file_path, info=True) }}
{{ log("Target table... : "~this, info=True) }}

{{
  config(
    materialized = 'incremental',
    alias        = 'STG_RAD_ADM',                  
    unique_key   = 'INPATIENT_ID',                   
    pre_hook = [
      "{{ get_materialization() }}",
      "{{ update_pre_data_load_task_run_stats(
           source('helix_analytics_de_premier_proj_raw', 'RAW_RAD_ADM'),     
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
    RAW_RAD_ADM.INPATIENT_ID                AS INPATIENT_ID,
    RAW_RAD_ADM.PATIENT_ID                  AS PATIENT_ID,
    RAW_RAD_ADM.MRN                         AS MRN,
    RAW_RAD_ADM.NATIVE_ACCT_NUM_ID          AS NATIVE_ACCT_NUM_ID,
    TO_DATE(RAW_RAD_ADM.ADM_DATE,'YYYY-MM-DD')   AS ADM_DATE,
    TO_DATE(RAW_RAD_ADM.DISCH_DATE,'YYYY-MM-DD') AS DISCH_DATE,
    RAW_RAD_ADM.AGE                         AS AGE,
    RAW_RAD_ADM.INSURANCE_ID                AS INSURANCE_ID,
    RAW_RAD_ADM.ER_VISIT_ID                 AS ER_VISIT_ID,
    RAW_RAD_ADM.ADM_NS_ID                   AS ADM_NS_ID,
    RAW_RAD_ADM.DISCH_NS_ID                 AS DISCH_NS_ID,
    RAW_RAD_ADM.DISPOSITION_ID              AS DISPOSITION_ID,
    RAW_RAD_ADM.DRG_ID                      AS DRG_ID,
    RAW_RAD_ADM.FACILITY_ID                 AS FACILITY_ID,
    RAW_RAD_ADM.ADM_ATTEND_ID               AS ADM_ATTEND_ID,
    RAW_RAD_ADM.DISCH_ATTEND_ID             AS DISCH_ATTEND_ID,
    RAW_RAD_ADM.NURSING_STATION_ID          AS NURSING_STATION_ID,
    RAW_RAD_ADM.SERVICE_ID                  AS SERVICE_ID,
    RAW_RAD_ADM.NATIVE_INSURANCE_LOB_CODE   AS NATIVE_INSURANCE_LOB_CODE,
    RAW_RAD_ADM.CMS_YN                      AS CMS_YN,
    RAW_RAD_ADM.ADMIT_REFERRAL_SOURCE_ID    AS ADMIT_REFERRAL_SOURCE_ID,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

FROM    
    {{ source('helix_analytics_de_premier_proj_raw', 'RAW_RAD_ADM') }} RAW_RAD_ADM

{% if is_incremental() %}
    WHERE RAW_RAD_ADM.ADM_DATE > (
              SELECT COALESCE(MAX(ADM_DATE),'1900-01-01')
              FROM {{ this }}
          )
      AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
