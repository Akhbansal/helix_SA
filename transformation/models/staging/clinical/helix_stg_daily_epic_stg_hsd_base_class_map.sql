
--Model to load incremental data from STG_HSD_BASE_CLASS_MAP

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_HSD_BASE_CLASS_MAP',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_HSD_BASE_CLASS_MAP'),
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
    RAW_HSD_BASE_CLASS_MAP.PROFILE_ID AS PROFILE_ID,
    RAW_HSD_BASE_CLASS_MAP.LINE AS LINE,
    RAW_HSD_BASE_CLASS_MAP.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_HSD_BASE_CLASS_MAP.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_HSD_BASE_CLASS_MAP.ACCT_CLASS_MAP_C AS ACCT_CLASS_MAP_C,
    RAW_HSD_BASE_CLASS_MAP.BASE_CLASS_MAP_C AS BASE_CLASS_MAP_C,
    RAW_HSD_BASE_CLASS_MAP.MAPPING_ACTIVE_F_YN AS MAPPING_ACTIVE_F_YN,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_HSD_BASE_CLASS_MAP.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_HSD_BASE_CLASS_MAP") }} RAW_HSD_BASE_CLASS_MAP
    

{% if is_incremental() %}
    WHERE RAW_HSD_BASE_CLASS_MAP.LAST_MODIFIED_DATE > (select COALESCE(max(STG_HSD_BASE_CLASS_MAP.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        