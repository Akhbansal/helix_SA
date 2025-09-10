
--Model to load incremental data from DIM_ECHO_CLINICAL_DEPARTMENT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_ECHO_CLINICAL_DEPARTMENT',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ECHO_CLINICAL_DEPARTMENT'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","{{ set_query_tagging() }}",
    "TRUNCATE TABLE {{this}}"],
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
    -- STG_CLARITY_ECHO_CLINICAL_DEPARTMENT.NATIVE_DEPARTMENT_ID AS NATIVE_DEPARTMENT_ID,
    STG_CLARITY_ECHO_CLINICAL_DEPARTMENT.CLINICAL_DEPARTMENT_DESCRIPTION AS CLINICAL_DEPARTMENT_DESCRIPTION,
    COALESCE(
            (SELECT MAX(CLINICAL_DEPARTMENT_ID_SK) 
            FROM {{ this }}), 0
        ) + ROW_NUMBER() OVER (ORDER BY CLINICAL_DEPARTMENT_DESCRIPTION) AS CLINICAL_DEPARTMENT_ID_SK,
    'ECHO' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_echo_clinical_department") }} STG_CLARITY_ECHO_CLINICAL_DEPARTMENT
    

{% if is_incremental() %}
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        