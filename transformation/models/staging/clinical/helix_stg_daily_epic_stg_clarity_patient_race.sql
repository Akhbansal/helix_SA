
--Model to load incremental data from STG_CLARITY_PATIENT_RACE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PATIENT_RACE',
    unique_key=['PAT_ID','PATIENT_RACE_C'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_PATIENT_RACE'),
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
    RAW_CLARITY_PATIENT_RACE.PAT_ID AS PAT_ID,
    RAW_CLARITY_PATIENT_RACE.LINE AS LINE,
    RAW_CLARITY_PATIENT_RACE.PATIENT_RACE_C AS PATIENT_RACE_C,
    RAW_CLARITY_PATIENT_RACE.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_CLARITY_PATIENT_RACE.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_PATIENT_RACE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_PATIENT_RACE") }} RAW_CLARITY_PATIENT_RACE
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_PATIENT_RACE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_PATIENT_RACE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        