
--Model to load incremental data from DIM_WORKERS_COMP_LOCATION

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_WORKERS_COMP_LOCATION',
    unique_key='UNIT_CD',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_CV_LOCATIONS'),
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
    COALESCE(
                (SELECT MAX(WORK_COMP_LOCATION_ID_SK)
                FROM {{ source('helix_analytics_de_proj_cdw','DIM_WORKERS_COMP_LOCATION')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY STG_CLARITY_CV_LOCATIONS.LL1_CD)  AS WORK_COMP_LOCATION_ID_SK,
    STG_CLARITY_CV_LOCATIONS.LL1_CD AS UNIT_CD,
    STG_CLARITY_CV_LOCATIONS.LL1_NAME AS UNIT_NAME,
    STG_CLARITY_CV_LOCATIONS.LL2_CD AS DEPARTMENT_CD,
    STG_CLARITY_CV_LOCATIONS.LL2_NAME AS DEPARTMENT_NAME,
    STG_CLARITY_CV_LOCATIONS.LL3_CD AS LL3_CD,
    STG_CLARITY_CV_LOCATIONS.LL3_NAME AS LL3_NAME,
    STG_CLARITY_CV_LOCATIONS.LL4_CD AS HOSPITAL_CD,
    STG_CLARITY_CV_LOCATIONS.LL4_NAME AS HOSPITAL_NAME,
    STG_CLARITY_CV_LOCATIONS.LL5_CD AS ORG_CD,
    STG_CLARITY_CV_LOCATIONS.LL5_NAME AS ORG_NAME,
    STG_CLARITY_CV_LOCATIONS.LL1_ADDRESS AS UNIT_ADDRESS,
    STG_CLARITY_CV_LOCATIONS.LL1_CITY AS UNIT_CITY,
    STG_CLARITY_CV_LOCATIONS.LL1_STATE AS UNIT_STATE,
    STG_CLARITY_CV_LOCATIONS.LL1_ZIP AS UNIT_ZIP,
    STG_CLARITY_CV_LOCATIONS.ACTIVE AS ACTIVE,
    'EPIC' AS DATA_SOURCE_NAME,
   sysdate() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_cv_locations") }} STG_CLARITY_CV_LOCATIONS
    

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        