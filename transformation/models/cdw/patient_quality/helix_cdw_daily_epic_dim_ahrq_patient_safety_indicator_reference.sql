
--Model to load incremental data from DIM_AHRQ_PATIENT_SAFETY_INDICATOR_REFERENCE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_PATIENT_SAFETY_INDICATOR_REFERENCE',
    unique_key='PATIENT_SAFETY_INDICATOR_REFERENCE_ID_SK',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF'),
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
    STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF.PAT_SAFETY_INDICATOR_REF_KEY AS PATIENT_SAFETY_INDICATOR_REFERENCE_ID_SK,
    STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF.MEASURE_ALT_DESC AS MEASURE_ALTERNATE_DESCRIPTION,
    STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF.AHRQ_REFERENCE_RATE AS AHRQ_REFERENCE_RATE,
    STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF.AHRQ_REFERENCE_RATE_ADJ AS AHRQ_REFERENCE_RATE_ADJ,
    STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF.AHRQ_SIGNAL_VARIANCE AS AHRQ_SIGNAL_VARIANCE,
    STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF.NQF_WEIGHT AS NQF_WEIGHT,
    STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF.PSI_IQI_VERSION AS PSI_IQI_VERSION_ID,
    STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF.ICD_VER_IND AS ICD_VER_INDICATOR,
    STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF.PPN_TYPE AS PPN_TYPE,
    STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF.MEASURE_CODE AS MEASURE_CODE,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_prem_pat_safety_indicator_ref") }} STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF
    

{% if is_incremental() %}
    WHERE STG_CLARITY_PREM_PAT_SAFETY_INDICATOR_REF.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_AHRQ_PATIENT_SAFETY_INDICATOR_REFERENCE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        