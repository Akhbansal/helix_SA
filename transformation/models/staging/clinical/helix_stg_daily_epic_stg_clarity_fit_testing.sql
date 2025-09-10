
--Model to load incremental data from STG_CLARITY_FIT_TEST_DETAILS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_FIT_TESTING',
    unique_key='FIT_TEST_ID_SK',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_cority', 'RAW_FITTESTDETAILS'),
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
    RAW_CORITY_FIT_TESTING.EZID AS EZID,
    COALESCE(
            (SELECT MAX(FIT_TEST_ID_SK) 
            FROM {{ this }}), 0
        ) + ROW_NUMBER() OVER (ORDER BY EZID) AS FIT_TEST_ID_SK,
    RAW_CORITY_FIT_TESTING.LATESTRESPIRATORYQUESTIONNAIRE AS LATEST_REPIRATORY_QUESTIONNAIRE,
    RAW_CORITY_FIT_TESTING.LATESTN95FITTEST AS LATEST_N95_FITTEST,
    RAW_CORITY_FIT_TESTING.EMPSTATUS AS EMP_STATUS,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_cority", "RAW_FITTESTDETAILS") }} RAW_CORITY_FIT_TESTING
    

{% if is_incremental() %}
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        