-- TRunc & Reload
--Model to load incremental data from STG_AHRQ_PATIENT_SAFETY_INDICATORS90

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_AHRQ_PATIENT_SAFETY_INDICATORS90',
    unique_key=['PATIENT_ID','ADMIT_DATE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_PATIENT_SAFETY_INDICATORS90'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","truncate table  IF EXISTS {{this}} ","{{ set_query_tagging() }}"],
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
  COALESCE(
            (SELECT MAX(STG_AHRQ_PATIENT_SAFETY_INDICATORS90.PAT_SAFETY_INDICATOR_90_KEY)
            FROM {{ source('helix_analytics_de_proj_stg','STG_AHRQ_PATIENT_SAFETY_INDICATORS90')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY PATIENT_ID,ADMIT_DATE) AS PAT_SAFETY_INDICATOR_90_KEY,  
    AHRQ_PATIENT_SAFETY_INDICATORS90.ADMIT_DATE AS ADMIT_DATE,
    AHRQ_PATIENT_SAFETY_INDICATORS90.DISCHARGE_DATE AS DISCHARGE_DATE,
    AHRQ_PATIENT_SAFETY_INDICATORS90.FACILITY_ID AS FACILITY_ID,
    AHRQ_PATIENT_SAFETY_INDICATORS90.I_O_FLAG AS I_O_FLAG,
    AHRQ_PATIENT_SAFETY_INDICATORS90.ICD_VER_IND AS ICD_VER_IND,
    AHRQ_PATIENT_SAFETY_INDICATORS90.MEASURE_CODE AS MEASURE_CODE,
    AHRQ_PATIENT_SAFETY_INDICATORS90.METHOD_TYPE AS METHOD_TYPE,
    AHRQ_PATIENT_SAFETY_INDICATORS90.MEDICAL_RECORD AS MEDICAL_RECORD,
    AHRQ_PATIENT_SAFETY_INDICATORS90.PATIENT_ID AS PATIENT_ID,
    AHRQ_PATIENT_SAFETY_INDICATORS90.PAT_MEASURE_EXP_CMS_DEN AS PAT_MEASURE_EXP_CMS_DEN,
    AHRQ_PATIENT_SAFETY_INDICATORS90.PAT_MEASURE_EXP_CMS_NUM AS PAT_MEASURE_EXP_CMS_NUM,
    AHRQ_PATIENT_SAFETY_INDICATORS90.PAT_MEASURE_EXP_CMS_VAR AS PAT_MEASURE_EXP_CMS_VAR,
    AHRQ_PATIENT_SAFETY_INDICATORS90.PAT_MEASURE_EXP_DEN AS PAT_MEASURE_EXP_DEN,
    AHRQ_PATIENT_SAFETY_INDICATORS90.PAT_MEASURE_EXP_NUM AS PAT_MEASURE_EXP_NUM,
    AHRQ_PATIENT_SAFETY_INDICATORS90.PAT_MEASURE_EXP_VAR AS PAT_MEASURE_EXP_VAR,
    AHRQ_PATIENT_SAFETY_INDICATORS90.PAT_MEASURE_OBS_CMS_DEN AS PAT_MEASURE_OBS_CMS_DEN,
    AHRQ_PATIENT_SAFETY_INDICATORS90.PAT_MEASURE_OBS_CMS_NUM AS PAT_MEASURE_OBS_CMS_NUM,
    AHRQ_PATIENT_SAFETY_INDICATORS90.PAT_MEASURE_OBS_DEN AS PAT_MEASURE_OBS_DEN,
    AHRQ_PATIENT_SAFETY_INDICATORS90.PAT_MEASURE_OBS_NUM AS PAT_MEASURE_OBS_NUM,
  AHRQ_PATIENT_SAFETY_INDICATORS90.PSI_IQI_VERSION AS PSI_IQI_VERSION,
    'PREMIER' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_PATIENT_SAFETY_INDICATORS90") }} AHRQ_PATIENT_SAFETY_INDICATORS90
    

{% if is_incremental() %}
    
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        