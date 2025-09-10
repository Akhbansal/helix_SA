
--Model to load incremental data from STG_CLARITY_ZC_RACE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PSI_IQI_VERSION',
    unique_key='PSI_IQI_VERSION',
    pre_hook=["{{ get_materialization() }}",
    "{{ set_query_tagging() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw', 'FACT_AHRQ_PATIENT_SAFETY_INDICATOR_90'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}"],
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
    FACT_AHRQ_PATIENT_SAFETY_INDICATOR_90.PSI_IQI_VERSION AS PSI_IQI_VERSION_KEY,
    MAX(FACT_AHRQ_PATIENT_SAFETY_INDICATOR_90.ADMIT_DATE) AS VERSION_START_DT,
    MIN(FACT_AHRQ_PATIENT_SAFETY_INDICATOR_90.DISCHARGE_DATE) AS VERSION_END_DT,
    FACT_AHRQ_PATIENT_SAFETY_INDICATOR_90.PSI_IQI_VERSION AS PSI_IQI_VERSION,
    CASE WHEN DIM_AHRQ_PATIENT_SAFETY_INDICATOR_REFERENCE.PSI_IQI_VERSION_ID is null THEN 0 ELSE 1 END AS ACTIVE_FLAG,
    'EPIC' AS DATA_SOURCE_NAME,
    CURRENT_TIMESTAMP() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_cdw", "FACT_AHRQ_PATIENT_SAFETY_INDICATOR_90") }} FACT_AHRQ_PATIENT_SAFETY_INDICATOR_90
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_AHRQ_PATIENT_SAFETY_INDICATOR_REFERENCE') }} DIM_AHRQ_PATIENT_SAFETY_INDICATOR_REFERENCE 
	ON DIM_AHRQ_PATIENT_SAFETY_INDICATOR_REFERENCE.PSI_IQI_VERSION_ID = FACT_AHRQ_PATIENT_SAFETY_INDICATOR_90.PSI_IQI_VERSION	

{% if is_incremental() %}
    WHERE 
    -- DIM_AHRQ_PATIENT_SAFETY_INDICATOR_REFERENCE.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})   
    -- AND
     {{ get_restartability_code(var('batch_name'),var('job_name')) }}
    GROUP BY DIM_AHRQ_PATIENT_SAFETY_INDICATOR_REFERENCE.PSI_IQI_VERSION_ID,
     FACT_AHRQ_PATIENT_SAFETY_INDICATOR_90.PSI_IQI_VERSION
{% endif %}