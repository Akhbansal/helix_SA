
--Model to load incremental data from DIM_FIT_TESTING

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_FIT_TESTING',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_FIT_TESTING'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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
    STG_CLARITY_FIT_TESTING.FIT_TEST_ID_SK AS FIT_TEST_ID_SK,
    1 AS TOTAL_FIT_EMPLOYEE,
    STG_CLARITY_FIT_TESTING.EZID AS EMPLOYEE_NUMBER,
    IFF(DIM_EMPLOYEE.EMPLOYEE_ID_SK IS NULL, -1, DIM_EMPLOYEE.EMPLOYEE_ID_SK) AS EMPLOYEE_ID,
    STG_CLARITY_FIT_TESTING.LATEST_REPIRATORY_QUESTIONNAIRE AS LATEST_QUESTIONNAIRE,
    STG_CLARITY_FIT_TESTING.LATEST_N95_FITTEST AS LATEST_N95_FIT_TEST,
    STG_CLARITY_FIT_TESTING.EMP_STATUS AS EMPLOYEE_STATUS,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_fit_testing") }} STG_CLARITY_FIT_TESTING
    LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_EMPLOYEE") }} DIM_EMPLOYEE
    ON DIM_EMPLOYEE.EMPLOYEE_NUMBER = STG_CLARITY_FIT_TESTING.EZID
    

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        