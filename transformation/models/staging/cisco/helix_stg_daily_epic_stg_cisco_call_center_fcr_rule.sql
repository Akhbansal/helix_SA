
--Model to load incremental data from STG_CISCO_CALL_CENTER_FCR_RULE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CISCO_CALL_CENTER_FCR_RULE',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_cisco', 'RAW_V_FCR'),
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
    (SELECT CASE WHEN MAX(FCR_RULE_KEY)=NULL THEN 1 ELSE MAX(FCR_RULE_KEY)+1 END AS FCR_RULE_KEY FROM {{this}}) AS FCR_RULE_KEY,
    RAW_V_FCR.CALL_VARIABLE9 AS CALL_VARIABLE9,
    RAW_V_FCR.CALL_VARIABLE10 AS CALL_VARIABLE10,
    RAW_V_FCR.CALL_RESULT AS CALL_RESULT,
    RAW_V_FCR.INCLUDE_FCR AS INCLUDE_FCR,
    RAW_V_FCR.FCR AS FCR,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_V_FCR.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source('helix_analytics_de_proj_raw_cisco','RAW_V_FCR') }} RAW_V_FCR
    
{% if is_incremental() %}
    WHERE RAW_V_FCR.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CISCO_CALL_CENTER_FCR_RULE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        