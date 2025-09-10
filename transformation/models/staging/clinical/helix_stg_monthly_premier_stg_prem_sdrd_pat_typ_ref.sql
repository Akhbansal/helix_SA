-- TRunc & Reload
--Model to load incremental data from 

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PREM_STNDRD_PAT_TYPE_REF',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_PREMIER_STANDARD_PATIENT_TYPES_REFERENCE'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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
 
    LPAD(CAST(TYP_REF.PCD_PATIENT_TYPE AS VARCHAR), 2, '0') as PCD_PATIENT_TYPE,
    TYP_REF.PCD_PATIENT_TYPE_DESC as PCD_PATIENT_TYPE_DESC,
    LPAD(CAST(TYP_REF.PATIENT_TYPE_SUMMARY AS VARCHAR), 2, '0') as PATIENT_TYPE_SUMMARY,
    CAST(TYP_REF.SKILLED_NURSING_INDICATOR AS VARCHAR) as SKILLED_NURSING_INDICATOR,
    TYP_REF.SKILLED_NURSING_IND_DESC as SKILLED_NURSING_IND_DESC,
    TYP_REF.PAT_TYPE_SUMMARY_DESC as PATIENT_TYPE_SUMMARY_DESC,
    'PREMIER' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_PREMIER_STANDARD_PATIENT_TYPES_REFERENCE") }} TYP_REF

{% if is_incremental() %}
    -- WHERE AHRQ_PATIENT_SAFETY_INDICATOR90.LAST_MODIFIED_DATE > (select COALESCE(max(AHRQ_PATIENT_SAFETY_INDICATORS90.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
