
--Model to load incremental data from STG_AHRQ_PATIENT_SAFETY_MEASURE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_AHRQ_PATIENT_SAFETY_MEASURE',
    unique_key=['MEASURE_CODE','ICD_VER_IND','PSI_IQI_VERSION'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name'),
        'SOURCE_LAST_MODIFIED_UTC'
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



SELECT 

NULL AS AHRQ_PAT_SAFETY_MEASURES_ID_SK,
    (SELECT CASE 
        WHEN MAX(AHRQ_PAT_SAFETY_MEASURES_KEY) IS NULL THEN 1 
        ELSE MAX(AHRQ_PAT_SAFETY_MEASURES_KEY) + 1 
        END AS AHRQ_PAT_SAFETY_MEASURES_KEY FROM {{this}}) AS AHRQ_PAT_SAFETY_MEASURES_KEY,
-- RAW_AHRQ_PATIENT_SAFETY_MEASURE.AHRQ_PAT_SAFETY_MEASURES_KEY	AS AHRQ_PAT_SAFETY_MEASURES_KEY,
RAW_AHRQ_PATIENT_SAFETY_MEASURE.MEASURE_ALT_DESC	AS MEASURE_ALT_DESC,
RAW_AHRQ_PATIENT_SAFETY_MEASURE.MEASURE_CODE	AS MEASURE_CODE,
RAW_AHRQ_PATIENT_SAFETY_MEASURE.AHRQ_REFERENCE_RATE	AS AHRQ_REFERENCE_RATE,
RAW_AHRQ_PATIENT_SAFETY_MEASURE.AHRQ_REFERENCE_RATE_ADJ	AS AHRQ_REFERENCE_RATE_ADJ,
RAW_AHRQ_PATIENT_SAFETY_MEASURE.AHRQ_SIGNAL_VARIANCE	AS AHRQ_SIGNAL_VARIANCE,
RAW_AHRQ_PATIENT_SAFETY_MEASURE.ICD_VER_IND	AS ICD_VER_IND,
RAW_AHRQ_PATIENT_SAFETY_MEASURE.NQF_WEIGHT	AS NQF_WEIGHT,
RAW_AHRQ_PATIENT_SAFETY_MEASURE.PPN_TYPE	AS PPN_TYPE,
RAW_AHRQ_PATIENT_SAFETY_MEASURE.PSI_IQI_VERSION	AS PSI_IQI_VERSION,
NULL	AS ETL_DELETE_FLG,
'PREMIER' AS DATA_SOURCE_NAME,
RAW_AHRQ_PATIENT_SAFETY_MEASURE.SOURCE_LAST_MODIFIED_UTC AS LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_PATIENT_SAFETY_INDICATOR_REFERENCE") }} RAW_AHRQ_PATIENT_SAFETY_MEASURE
    

{% if is_incremental() %}
    WHERE RAW_AHRQ_PATIENT_SAFETY_MEASURE.SOURCE_LAST_MODIFIED_UTC > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
         AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
