
--Model to load incremental data from DIM_AHRQ_QUALITY_MEASURE_REFERENCE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_QUALITY_MEASURE_REFERENCE',
    unique_key='QLTY_MEASURE_IND_REFERENCE_ID_SK',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_PREM_QLTY_MEASURE_IND_REF'),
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
    STG_CLARITY_PREM_QLTY_MEASURE_IND_REF.QLTY_MEASURE_IND_REF_KEY AS QLTY_MEASURE_IND_REFERENCE_ID_SK,
    STG_CLARITY_PREM_QLTY_MEASURE_IND_REF.QMR_MEASURE_CODE AS QMR_MEASURE_CODE,
    STG_CLARITY_PREM_QLTY_MEASURE_IND_REF.QMR_MEASURE_TYPE AS QMR_MEASURE_TYPE,
    STG_CLARITY_PREM_QLTY_MEASURE_IND_REF.QMR_MEASURE_DESC AS QMR_MEASURE_DESCRIPTION,
    STG_CLARITY_PREM_QLTY_MEASURE_IND_REF.QMR_MEASURE_CAT AS QMR_MEASURE_CATEGORY,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_PREM_QLTY_MEASURE_IND_REF.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_prem_qlty_measure_ind_ref") }} STG_CLARITY_PREM_QLTY_MEASURE_IND_REF
    

{% if is_incremental() %}
    WHERE STG_CLARITY_PREM_QLTY_MEASURE_IND_REF.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_AHRQ_QUALITY_MEASURE_REFERENCE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        