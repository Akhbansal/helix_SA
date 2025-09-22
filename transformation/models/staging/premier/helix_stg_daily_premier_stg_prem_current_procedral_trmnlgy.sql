
--Model to load incremental data from STG_PREM_CURRENT_PROCEDURAL_TERMINOLOGY	


--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PREM_CURRENT_PROCEDURAL_TERMINOLOGY',
    unique_key='CPT_CODE',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_CURRENT_PROCEDURAL_TERMINOLOGY'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name'),'SOURCE_LAST_MODIFIED_UTC'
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
RAW_PCPT.CPT_CODE,
RAW_PCPT.CPT_DESC,
RAW_PCPT.SOURCE_LAST_MODIFIED_UTC AS LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_CURRENT_PROCEDURAL_TERMINOLOGY") }} RAW_PCPT
    
{% if is_incremental() %}
    WHERE RAW_PCPT.SOURCE_LAST_MODIFIED_UTC > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        