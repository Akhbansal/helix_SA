
--Model to load incremental data from FACT_MHS_CORE_MEASURE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_MHS_CORE_MEASURE',
    unique_key=['AS_OF_DATE','DEPARTMENT_ID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_MHS_CORE_MEASURE'),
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
    STG_MHS_CORE_MEASURE.MHS_CORE_MEASURE_ID AS MHS_CORE_MEASURE_ID_SK,
    STG_MHS_CORE_MEASURE.DEPARTMENT_ID AS DEPARTMENT_ID,
    STG_MHS_CORE_MEASURE.AS_OF_DATE AS AS_OF_DATE,
    STG_MHS_CORE_MEASURE.CPOE_NUMERATOR AS CPOE_NUMERATOR,
    STG_MHS_CORE_MEASURE.CPOE_DENOMINATOR AS CPOE_DENOMINATOR,
    STG_MHS_CORE_MEASURE.BCMA_NUMERATOR AS BCMA_NUMERATOR,
    STG_MHS_CORE_MEASURE.BCMA_DENOMINATOR AS BCMA_DENOMINATOR,
    STG_MHS_CORE_MEASURE.MU_NUMERATOR AS MU_NUMERATOR,
    STG_MHS_CORE_MEASURE.MU_DENOMINATOR AS MU_DENOMINATOR,
    STG_MHS_CORE_MEASURE.RIS_VOLUME AS RIS_VOLUME,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_MHS_CORE_MEASURE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref('helix_stg_daily_epic_stg_mhs_core_measure')}} STG_MHS_CORE_MEASURE
    

{% if is_incremental() %}
    WHERE STG_MHS_CORE_MEASURE.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_MHS_CORE_MEASURE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        