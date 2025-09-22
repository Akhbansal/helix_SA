--Model to load incremental data to STG_JOB_CLASS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_JOB_CLASS',
    unique_key='NATIVE_JOB_CLASS_CD',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_workers_comp', 'RAW_WORKERS_COMP_DIM_JOB_CLASS'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name'),
        'SOURCE_LAST_MODIFIED_UTC'
    )}}","{{ set_query_tagging() }}","TRUNCATE TABLE {{ this }}"],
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
    RAW_JOB_CLASS.JOBCLASSCODE_DESCRIPTION AS JOB_CLASS_CD_DESCRIPTION,
    RAW_JOB_CLASS.JOBCLASSCODE AS NATIVE_JOB_CLASS_CD,
    RAW_JOB_CLASS.SOURCE_LAST_MODIFIED_UTC AS LAST_MODIFIED_DATE,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_workers_comp", "RAW_WORKERS_COMP_DIM_JOB_CLASS") }} RAW_JOB_CLASS

        

{% if is_incremental() %}
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }} 
{% endif %}

        