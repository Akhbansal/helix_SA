
--Model to load incremental data from STG_CISCO_CALL_CENTER_SKILL_GROUP

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CISCO_CALL_CENTER_SKILL_GROUP',
    unique_key='CISCO_SKILL_TARGET_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_cisco', 'RAW_T_SKILL_GROUP'),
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
    RAW_T_SKILL_GROUP.PERIPHERALNAME AS PERIPHERAL_NAME,
    RAW_T_SKILL_GROUP.BASESKILLTARGETID AS CISCO_SKILL_TARGET_ID,
    RAW_T_SKILL_GROUP.DESCRIPTION AS DESCRIPTION,
    'EPIC' AS DATA_SOURCE_NAME,
    CURRENT_TIMESTAMP() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source('helix_analytics_de_proj_raw_cisco','RAW_T_SKILL_GROUP') }} RAW_T_SKILL_GROUP
    
{% if is_incremental() %}
    WHERE 
    -- RAW_T_SKILL_GROUP.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CISCO_CALL_CENTER_SKILL_GROUP.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    -- AND   
    {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        