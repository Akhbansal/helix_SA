
--Model to load incremental data from STG_CLARITY_PREM_QLTY_MEASURE_IND_REF

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PREM_QLTY_MEASURE_IND_REF',
    unique_key='QLTY_MEASURE_IND_REF_KEY',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_QUALITY_MEASURE_INDICATORS_REFERENCE'),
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
    (SELECT CASE WHEN MAX(QLTY_MEASURE_IND_REF_KEY)=NULL THEN 1 ELSE MAX(QLTY_MEASURE_IND_REF_KEY)+1 END AS QLTY_MEASURE_IND_REF_KEY FROM {{this}}) AS QLTY_MEASURE_IND_REF_KEY,
    RAW_PREM_QUALITY_MEASURE_INDICATORS_REFERENCE.QMR_MEASURE_CODE AS QMR_MEASURE_CODE,
    RAW_PREM_QUALITY_MEASURE_INDICATORS_REFERENCE.QMR_MEASURE_TYPE AS QMR_MEASURE_TYPE,
    RAW_PREM_QUALITY_MEASURE_INDICATORS_REFERENCE.QMR_MEASURE_DESC AS QMR_MEASURE_DESC,
    RAW_PREM_QUALITY_MEASURE_INDICATORS_REFERENCE.QMR_MEASURE_CAT AS QMR_MEASURE_CAT,
    'PREMIER' AS DATA_SOURCE_NAME,
    RAW_PREM_QUALITY_MEASURE_INDICATORS_REFERENCE.SOURCE_LAST_MODIFIED_UTC AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_QUALITY_MEASURE_INDICATORS_REFERENCE") }} RAW_PREM_QUALITY_MEASURE_INDICATORS_REFERENCE
    

{% if is_incremental() %}
   -- WHERE RAW_CLARITY_PREM_QULTY_MSRE_INDCTRS_RFRNCE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_PREM_QLTY_MEASURE_IND_REF.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        