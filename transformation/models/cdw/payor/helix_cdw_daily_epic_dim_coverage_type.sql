
--Model to load incremental data from DIM_COVERAGE_TYPE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_COVERAGE_TYPE',
    unique_key='NATIVE_COVERAGE_TYPE_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_COVERAGE_TYPE'),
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
    -- (SELECT CASE WHEN MAX(COVERAGE_TYPE_ID_SK)=NULL THEN 1 ELSE MAX(COVERAGE_TYPE_ID_SK)+1 END AS COVERAGE_TYPE_ID_SK FROM {{this}}) AS COVERAGE_TYPE_ID_SK,
    TO_CHAR(STG_CLARITY_ZC_COVERAGE_TYPE.COVERAGE_TYPE_C) AS NATIVE_COVERAGE_TYPE_ID,
    COALESCE(
            (SELECT MAX(NATIVE_COVERAGE_TYPE_ID) 
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_COVERAGE_TYPE')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY NATIVE_COVERAGE_TYPE_ID) AS COVERAGE_TYPE_ID_SK,
    
    STG_CLARITY_ZC_COVERAGE_TYPE.NAME AS COVERAGE_TYPE_DESCRIPTION,
    STG_CLARITY_ZC_COVERAGE_TYPE.ABBR AS COVERAGE_TYPE_CODE,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_zc_coverage_type") }} STG_CLARITY_ZC_COVERAGE_TYPE
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_CLARITY_ZC_COVERAGE_TYPE.COVERAGE_TYPE_C) = lower(C.NATIVE_COVERAGE_TYPE_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        