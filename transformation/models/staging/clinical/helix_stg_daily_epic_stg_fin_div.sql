
--Model to load incremental data from STG_FIN_DIV

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_FIN_DIV',
    unique_key='FIN_DIV_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_FIN_DIV'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","
    {{ set_query_tagging() }}"],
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
    RAW_FIN_DIV.FIN_DIV_ID AS FIN_DIV_ID,
    RAW_FIN_DIV.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_FIN_DIV.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_FIN_DIV.FIN_DIV_NM AS FIN_DIV_NM,
    RAW_FIN_DIV.ABBR AS ABBR,
    RAW_FIN_DIV.RPT_GRP_1 AS RPT_GRP_1,
    RAW_FIN_DIV.RPT_GRP_2 AS RPT_GRP_2,
    RAW_FIN_DIV.RPT_GRP_3 AS RPT_GRP_3,
    RAW_FIN_DIV.RPT_GRP_4 AS RPT_GRP_4,
    RAW_FIN_DIV.RPT_GRP_5 AS RPT_GRP_5,
    RAW_FIN_DIV.RPT_GRP_6 AS RPT_GRP_6,
    RAW_FIN_DIV.RPT_GRP_7 AS RPT_GRP_7,
    RAW_FIN_DIV.RPT_GRP_8 AS RPT_GRP_8,
    RAW_FIN_DIV.RPT_GRP_9 AS RPT_GRP_9,
    RAW_FIN_DIV.RPT_GRP_10 AS RPT_GRP_10,
    RAW_FIN_DIV.RPT_GRP11_C AS RPT_GRP11_C,
    RAW_FIN_DIV.RPT_GRP12_C AS RPT_GRP12_C,
    RAW_FIN_DIV.RPT_GRP13_C AS RPT_GRP13_C,
    RAW_FIN_DIV.RPT_GRP14_C AS RPT_GRP14_C,
    RAW_FIN_DIV.RPT_GRP15_C AS RPT_GRP15_C,
    RAW_FIN_DIV.RPT_GRP16_C AS RPT_GRP16_C,
    RAW_FIN_DIV.RPT_GRP17_C AS RPT_GRP17_C,
    RAW_FIN_DIV.RPT_GRP18_C AS RPT_GRP18_C,
    RAW_FIN_DIV.RPT_GRP19_C AS RPT_GRP19_C,
    RAW_FIN_DIV.RPT_GRP20_C AS RPT_GRP20_C,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_FIN_DIV") }} RAW_FIN_DIV
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_FIN_DIV.FIN_DIV_ID) = lower(C.FIN_DIV_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        