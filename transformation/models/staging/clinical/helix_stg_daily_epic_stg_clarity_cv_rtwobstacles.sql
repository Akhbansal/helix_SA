
--Model to load incremental data from STG_CLARITY_CV_RTWOBSTACLES

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CV_RTWOBSTACLES',
    unique_key=['CNRLINK','RTW_ID','RTW_OBSTACLE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_workers_comp', 'RAW_WORKERS_COMP_FOJP_MONTEFIORE_RTWOBSTACLE'),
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
    RAW_CV_RTWOBSTACLES.RECTYPE AS RECTYPE,
    RAW_CV_RTWOBSTACLES.CNRLINK AS CNRLINK,
    RAW_CV_RTWOBSTACLES.RTW_ID AS RTW_ID,
    RAW_CV_RTWOBSTACLES.RTW_OBSTACLEID AS RTW_OBSTACLE,
    RAW_CV_RTWOBSTACLES.OBSTACLE_CATEGORY AS OBSTACLE_CATEGORY,
    RAW_CV_RTWOBSTACLES.OBSTACLE_TYPE AS OBSTACLE_TYPE,
    RAW_CV_RTWOBSTACLES.OBSTACLE_STATUS AS OBSTACLE_STATUS,
    RAW_CV_RTWOBSTACLES.OBSTACLE_EFFECTIVEDATE AS OBSTACLE_EFFECTIVEDATE,
    RAW_CV_RTWOBSTACLES.OBSTACLE_ENDDATE AS OBSTACLE_ENDDATE,
    RAW_CV_RTWOBSTACLES.OBSTACLE_COMMENT AS OBSTACLE_COMMENT,
    RAW_CV_RTWOBSTACLES.OBSTACLE_DELETEDFLAG AS OBSTACLE_DELETEDFLAG,
    RAW_CV_RTWOBSTACLES.OBSTACLE_DELETEDDATE AS OBSTACLE_DELETEDDATE,
    RAW_CV_RTWOBSTACLES.FILLER AS FILLER,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_workers_comp", "RAW_WORKERS_COMP_FOJP_MONTEFIORE_RTWOBSTACLE") }} RAW_CV_RTWOBSTACLES
    

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        