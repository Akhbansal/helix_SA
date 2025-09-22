
--Model to load incremental data from STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF',
    unique_key='PAT_SAFETY_INDICATOR_REF_KEY',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}","TRUNCATE TABLE {{this}}"],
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


        
SELECT 
--    (SELECT CASE WHEN MAX(PAT_SAFETY_INDICATOR_REF_KEY)=NULL THEN 1 ELSE MAX(PAT_SAFETY_INDICATOR_REF_KEY)+1 END AS PAT_SAFETY_INDICATOR_REF_KEY FROM {{this}}) AS PAT_SAFETY_INDICATOR_REF_KEY,
  COALESCE(
           (SELECT MAX(PAT_SAFETY_INDICATOR_REF_KEY) 
           FROM {{ this }}), 0
       ) + ROW_NUMBER() OVER (ORDER BY RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE.PSI_IQI_VERSION) AS PAT_SAFETY_INDICATOR_REF_KEY,
    RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE.MEASURE_ALT_DESC AS MEASURE_ALT_DESC,
    RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE.AHRQ_REFERENCE_RATE AS AHRQ_REFERENCE_RATE,
    RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE.AHRQ_REFERENCE_RATE_ADJ AS AHRQ_REFERENCE_RATE_ADJ,
    RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE.AHRQ_SIGNAL_VARIANCE AS AHRQ_SIGNAL_VARIANCE,
    RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE.NQF_WEIGHT AS NQF_WEIGHT,
    RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE.PSI_IQI_VERSION AS PSI_IQI_VERSION,
    RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE.ICD_VER_IND AS ICD_VER_IND,
    RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE.PPN_TYPE AS PPN_TYPE,
    RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE.MEASURE_CODE AS MEASURE_CODE,
    'PREMIER' AS DATA_SOURCE_NAME,
    RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE.SOURCE_LAST_MODIFIED_UTC AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE") }} RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE
    

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        