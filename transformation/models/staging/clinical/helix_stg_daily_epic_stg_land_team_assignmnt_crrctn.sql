
--Model to load incremental data from STG_CLARITY_LAND_TEAM_ASSIGNMNT_CRRCTN

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_LAND_TEAM_ASSIGNMNT_CRRCTN',
    unique_key='PAT_CANCER_COHORT_KEY',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_TEAM_ASSIGNMENT_CORRECTION'),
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
    RAW_TEAM_ASSIGNMENT_CORRECTION.PAT_CANCER_COHORT_KEY AS PAT_CANCER_COHORT_KEY,
    RAW_TEAM_ASSIGNMENT_CORRECTION.MRN AS MRN,
    RAW_TEAM_ASSIGNMENT_CORRECTION.CASE_NAME AS CASE_NAME,
    RAW_TEAM_ASSIGNMENT_CORRECTION.CURRENT_INTRDSCPLNRY_TEAM_KEY AS CURRENT_INTRDSCPLNRY_TEAM_KEY,
    RAW_TEAM_ASSIGNMENT_CORRECTION.NEW_INTRDSCPLNRY_TEAM_KEY AS NEW_INTRDSCPLNRY_TEAM_KEY,
    RAW_TEAM_ASSIGNMENT_CORRECTION.CURRENT_CANCER_OCCRRNC_TYPE_KEY AS CURRENT_CANCER_OCCRRNC_TYPE_KEY,
    RAW_TEAM_ASSIGNMENT_CORRECTION.NEW_CANCER_OCCRRNC_TYPE_KEY AS NEW_CANCER_OCCRRNC_TYPE_KEY,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_TEAM_ASSIGNMENT_CORRECTION.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_TEAM_ASSIGNMENT_CORRECTION") }} RAW_TEAM_ASSIGNMENT_CORRECTION
    

{% if is_incremental() %}
    WHERE RAW_TEAM_ASSIGNMENT_CORRECTION.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_LAND_TEAM_ASSIGNMNT_CRRCTN.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        