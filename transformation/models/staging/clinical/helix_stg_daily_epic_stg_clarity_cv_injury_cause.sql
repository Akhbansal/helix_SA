
--Model to load incremental data from STG_CLARITY_CV_INJURY_CAUSE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CV_INJURY_CAUSE',
    unique_key="INJURY_CODE",
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_workers_comp', 'RAW_WORKERS_COMP_DIM_CAUSE_OF_INJURY'),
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
    RAW_CV_INJURY_CAUSE.CODE AS INJURY_CODE,
    NULL AS INJURY_CAUSE,
    RAW_CV_INJURY_CAUSE.CAUSE_OF_INJURY_DETAIL AS INJURY_CAUSE_DETAIL,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_workers_comp", "RAW_WORKERS_COMP_DIM_CAUSE_OF_INJURY") }} RAW_CV_INJURY_CAUSE
    

{% if is_incremental() %}
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        