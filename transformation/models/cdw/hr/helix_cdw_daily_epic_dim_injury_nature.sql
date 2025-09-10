
--Model to load incremental data from DIM_INJURY_NATURE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_INJURY_NATURE',
    unique_key='NATIVE_INJURY_NATURE_CD',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_CV_INJURY_NATURE'),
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
            (SELECT MAX(INJURY_NATURE_ID_SK)
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_INJURY_NATURE')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY INJURY_NATURE_CD) AS INJURY_NATURE_ID_SK,
    STG_CLARITY_CV_INJURY_NATURE.INJURY_NATURE_CD AS NATIVE_INJURY_NATURE_CD,
    STG_CLARITY_CV_INJURY_NATURE.INJURY_NATURE_CD_DESC AS INJURY_NATURE_CD_DESCRIPTION,
    'EPIC' AS DATA_SOURCE_NAME,
    
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_cv_injury_nature") }} STG_CLARITY_CV_INJURY_NATURE
    

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        