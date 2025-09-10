
--Model to load incremental data from STG_CLARITY_ZC_RECORD_STAT_EPP

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_ZC_RECORD_STAT_EPP',
    unique_key='INTERNAL_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_ZC_RECORD_STAT_EPP'),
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
    RAW_ZC_RECORD_STAT_EPP.RECORD_STAT_EPP_C AS RECORD_STAT_EPP_C,
    RAW_ZC_RECORD_STAT_EPP.NAME AS NAME,
    RAW_ZC_RECORD_STAT_EPP.TITLE AS TITLE,
    RAW_ZC_RECORD_STAT_EPP.ABBR AS ABBR,
    RAW_ZC_RECORD_STAT_EPP.INTERNAL_ID AS INTERNAL_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_ZC_RECORD_STAT_EPP.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_ZC_RECORD_STAT_EPP") }} RAW_ZC_RECORD_STAT_EPP
    

{% if is_incremental() %}
    WHERE RAW_ZC_RECORD_STAT_EPP.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_ZC_RECORD_STAT_EPP.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        