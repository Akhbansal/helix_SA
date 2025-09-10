
--Model to load incremental data from DIM_ECHO_CLINICAL_PROVIDER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_ECHO_CLINICAL_PROVIDER',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ECHO_CLINICAL_PROVIDER'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","{{ set_query_tagging() }}","TRUNCATE TABLE {{this}}"],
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
    DR_ID AS DR_ID,
    NATIONAL_ID AS NATIONAL_ID,
    FAC_CD AS FACILITY_ID,
    FULL_NAME AS FACILITY_NAME,
    DR_LNAME AS LAST_NAME,
    DR_FNAME AS FIRST_NAME,
    DR_INAME AS MIDDLE_NAME,
    L_SECFILE AS DEPARTMENT_ID,
    OTEXT AS DEPARTMENT_NAME,
    SECNUM AS SECTION_ID,
    SEC_CD AS SEC_CD,
    SECTION AS SECTION_NAME,
    STAFF_CD AS STAFF_CD,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_echo_clinical_provider") }} STG_CLARITY_ECHO_CLINICAL_PROVIDER
    

{% if is_incremental() %}
    
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        