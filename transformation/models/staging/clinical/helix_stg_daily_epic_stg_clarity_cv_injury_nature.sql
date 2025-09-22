
--Model to load incremental data from STG_CLARITY_CV_INJURY_NATURE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CV_INJURY_NATURE',
    unique_key="INJURY_NATURE_CD",
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_workers_comp', 'RAW_WORKERS_COMP_DIM_NATURE_OF_INJURY'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","{{ set_query_tagging() }}",
    "TRUNCATE TABLE {{ this }}"],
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
    RAW_INJURY_NATURE.CODE AS INJURY_NATURE_CD,
    RAW_INJURY_NATURE.NATURE_OF_INJURY AS INJURY_NATURE_CD_DESC,
    'EPIC' AS DATA_SOURCE_NAME,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_workers_comp", "RAW_WORKERS_COMP_DIM_NATURE_OF_INJURY") }} RAW_INJURY_NATURE
    

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        