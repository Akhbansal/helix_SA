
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
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE'),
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


        
SELECT 
    (SELECT CASE WHEN MAX(PAT_SAFETY_INDICATOR_REF_KEY)=NULL THEN 1 ELSE MAX(PAT_SAFETY_INDICATOR_REF_KEY)+1 END AS PAT_SAFETY_INDICATOR_REF_KEY FROM {{this}}) AS PAT_SAFETY_INDICATOR_REF_KEY,
    RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE.MEASURE_ALT_DESC AS MEASURE_ALT_DESC,
    RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE.AHRQ_REFERENCE_RATE AS AHRQ_REFERENCE_RATE,
    RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE.AHRQ_REFERENCE_RATE_ADJ AS AHRQ_REFERENCE_RATE_ADJ,
    RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE.AHRQ_SIGNAL_VARIANCE AS AHRQ_SIGNAL_VARIANCE,
    RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE.NQF_WEIGHT AS NQF_WEIGHT,
    RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE.PSI_IQI_VERSION AS PSI_IQI_VERSION,
    RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE.ICD_VER_IND AS ICD_VER_IND,
    RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE.PPN_TYPE AS PPN_TYPE,
    RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE.MEASURE_CODE AS MEASURE_CODE,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE") }} RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_PREM_PATIENT_SFTY_INDCTR_RFNCE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        