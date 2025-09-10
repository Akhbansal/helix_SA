
--Model to load incremental data from FACT_RETURN_TO_WORK_OBSTACLE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_RETURN_TO_WORK_OBSTACLE',
    unique_key=['CLAIM_NUMBER','RTW_ID','RTW_OBSTACLE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_CV_RTWOBSTACLES'),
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
  COALESCE(
            (SELECT MAX(RTW_OBSTACLE_ID_SK)
            FROM {{ source('helix_analytics_de_proj_cdw','FACT_RETURN_TO_WORK_OBSTACLE')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY CNRLINK,RTW_ID,RTW_OBSTACLE) AS RTW_OBSTACLE_ID_SK,
      STG_CLARITY_CV_RTWOBSTACLES.RECTYPE AS RECORD_TYPE,
    STG_CLARITY_CV_RTWOBSTACLES.CNRLINK AS CLAIM_NUMBER,
    STG_CLARITY_CV_RTWOBSTACLES.RTW_ID AS RTW_ID,
    STG_CLARITY_CV_RTWOBSTACLES.RTW_OBSTACLE AS RTW_OBSTACLE,
    STG_CLARITY_CV_RTWOBSTACLES.OBSTACLE_CATEGORY AS OBSTACLE_CATEGORY,
    STG_CLARITY_CV_RTWOBSTACLES.OBSTACLE_TYPE AS OBSTACLE_TYPE,
    STG_CLARITY_CV_RTWOBSTACLES.OBSTACLE_STATUS AS OBSTACLE_STATUS,
    STG_CLARITY_CV_RTWOBSTACLES.OBSTACLE_EFFECTIVEDATE AS OBSTACLE_EFFECTIVE_DATE,
    STG_CLARITY_CV_RTWOBSTACLES.OBSTACLE_ENDDATE AS OBSTACLE_END_DATE,
    STG_CLARITY_CV_RTWOBSTACLES.OBSTACLE_COMMENT AS OBSTACLE_COMMENT,
    STG_CLARITY_CV_RTWOBSTACLES.OBSTACLE_DELETEDFLAG AS OBSTACLE_DELETED_FLAG,
    STG_CLARITY_CV_RTWOBSTACLES.OBSTACLE_DELETEDDATE AS OBSTACLE_DELETED_DATE,
    STG_CLARITY_CV_RTWOBSTACLES.FILLER AS FILLER,
    'EPIC' AS DATA_SOURCE_NAME,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_cv_rtwobstacles") }} STG_CLARITY_CV_RTWOBSTACLES
    

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        