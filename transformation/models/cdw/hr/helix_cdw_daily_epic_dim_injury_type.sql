
--Model to load incremental data from DIM_INJURY_TYPE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_INJURY_TYPE',
    unique_key='NATIVE_INJURY_TYPE_CD',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_CV_INJURY_TYPE'),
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
            (SELECT MAX(INJURY_TYPE_ID_SK)
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_INJURY_TYPE')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY INJURY_TYPE_CD) AS INJURY_TYPE_ID_SK,
    STG_CLARITY_CV_INJURY_TYPE.INJURY_TYPE_CD AS NATIVE_INJURY_TYPE_CD,
    STG_CLARITY_CV_INJURY_TYPE.INJURY_TYPE_CD_DESC AS INJURY_TYPE_CD_DESCRIPTION,
   DIM_INJURY_TYPE.INJURY_TYPE AS INJURY_TYPE,
    'EPIC' AS DATA_SOURCE_NAME,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_cv_injury_type") }} STG_CLARITY_CV_INJURY_TYPE
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_INJURY_TYPE') }} DIM_INJURY_TYPE
    on  To_CHAR(TO_NUMBER(DIM_INJURY_TYPE.NATIVE_INJURY_TYPE_CD))=TO_CHAR(TO_NUMBER(STG_CLARITY_CV_INJURY_TYPE.INJURY_TYPE_CD))


	
    

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        