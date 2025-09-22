
--Model to load incremental data from DIM_CALL_CENTER_QUEUE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_CALL_CENTER_QUEUE',
    unique_key=['ORGANIZATION','COMPANY','SPECIALTY','LANGUAGE','LINE_OF_BUSINESS','QUEUE_TYPE','CALL_TYPE','ENTERPRISE_NAME'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CISCO_CALL_CENTER_QUEUE'),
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
                (SELECT MAX(QUEUE_ID_SK)
                FROM {{ this }}), 0
        ) + ROW_NUMBER() OVER (ORDER BY ORGANIZATION,COMPANY,DEPARTMENT,LOB,TYPE_OF_CALL,CALL_TYPE,LANGUAGE,ENTERPRISE_NAME) AS QUEUE_ID_SK,
    STG_CISCO_CALL_CENTER_QUEUE.ORGANIZATION AS ORGANIZATION,
    STG_CISCO_CALL_CENTER_QUEUE.COMPANY AS COMPANY,
    STG_CISCO_CALL_CENTER_QUEUE.DEPARTMENT AS SPECIALTY,
    STG_CISCO_CALL_CENTER_QUEUE.LOB AS LINE_OF_BUSINESS,
    STG_CISCO_CALL_CENTER_QUEUE.CALL_TYPE AS QUEUE_TYPE,
    STG_CISCO_CALL_CENTER_QUEUE.LANGUAGE AS LANGUAGE,
    STG_CISCO_CALL_CENTER_QUEUE.TYPE_OF_CALL AS CALL_TYPE,
    STG_CISCO_CALL_CENTER_QUEUE.ENTERPRISE_NAME AS ENTERPRISE_NAME,
    STG_CISCO_CALL_CENTER_QUEUE.FCR_ELIGIBLE AS FCR_ELIGIBLE, 
    'CISCO' AS DATA_SOURCE_NAME,
    STG_CISCO_CALL_CENTER_QUEUE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_cisco_call_center_queue") }} STG_CISCO_CALL_CENTER_QUEUE
    

{% if is_incremental() %}
    WHERE STG_CISCO_CALL_CENTER_QUEUE.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_CALL_CENTER_QUEUE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        