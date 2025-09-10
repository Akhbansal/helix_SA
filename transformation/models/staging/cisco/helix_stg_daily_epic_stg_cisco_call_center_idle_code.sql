
--Model to load incremental data from STG_CISCO_CALL_CENTER_IDLE_CODE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CISCO_CALL_CENTER_IDLE_CODE',
    unique_key='REASON_CODE',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_cisco', 'RAW_V_AGENTIDLE'),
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
    RAW_V_AGENT_IDLE.DESCRIPTION AS DESCRIPTION,
    RAW_V_AGENT_IDLE.PRODUNPROD AS PRODUNPROD,
    RAW_V_AGENT_IDLE.SUBCATEGORY AS SUBCATEGORY,
    COALESCE(REASONCODE, 100000) AS REASON_CODE,
    'CISCO' AS DATA_SOURCE_NAME,
    CURRENT_TIMESTAMP() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_cisco","RAW_V_AGENTIDLE") }} RAW_V_AGENT_IDLE
    

{% if is_incremental() %}
    WHERE 
   
    {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        