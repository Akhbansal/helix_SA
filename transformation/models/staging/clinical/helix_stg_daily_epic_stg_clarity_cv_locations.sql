
--Model to load incremental data from STG_CLARITY_CV_LOCATIONS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CV_LOCATIONS',
    unique_key="LL1_CD",
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_workers_comp', 'RAW_WORKERS_COMP_MONTEFIORE_LOCATIONS'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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
    RAW_CV_LOCATIONS.LL1_CODE AS LL1_CD,
    RAW_CV_LOCATIONS.LL1_NAME AS LL1_NAME,
    RAW_CV_LOCATIONS.LL2_CODE AS LL2_CD,
    RAW_CV_LOCATIONS.LL2_NAME AS LL2_NAME,
    RAW_CV_LOCATIONS.LL3_CODE AS LL3_CD,
    RAW_CV_LOCATIONS.LL3_NAME AS LL3_NAME,
    RAW_CV_LOCATIONS.LL4_CODE AS LL4_CD,
    RAW_CV_LOCATIONS.LL4_NAME AS LL4_NAME,
    RAW_CV_LOCATIONS.LL5_CODE AS LL5_CD,
    RAW_CV_LOCATIONS.LL5_NAME AS LL5_NAME,
    RAW_CV_LOCATIONS.LL1_ADDRESS_1 AS LL1_ADDRESS,
    RAW_CV_LOCATIONS.LL1_CITY AS LL1_CITY,
    RAW_CV_LOCATIONS.LL1_STATE AS LL1_STATE,
    RAW_CV_LOCATIONS.LL1_ZIP AS LL1_ZIP,
    RAW_CV_LOCATIONS.ACTIVE AS ACTIVE,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_workers_comp", "RAW_WORKERS_COMP_MONTEFIORE_LOCATIONS") }} RAW_CV_LOCATIONS
    
{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}