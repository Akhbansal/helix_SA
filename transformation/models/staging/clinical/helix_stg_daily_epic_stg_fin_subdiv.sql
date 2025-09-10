
--Model to load incremental data from STG_FIN_SUBDIV

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_FIN_SUBDIV',
    unique_key='FIN_SUBDIV_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_FIN_SUBDIV'),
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
    RAW_FIN_SUBDIV.FIN_SUBDIV_ID AS FIN_SUBDIV_ID,
    RAW_FIN_SUBDIV.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_FIN_SUBDIV.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_FIN_SUBDIV.FIN_SUBDIV_NM AS FIN_SUBDIV_NM,
    RAW_FIN_SUBDIV.ABBR AS ABBR,
    RAW_FIN_SUBDIV.FIN_DIV_ID AS FIN_DIV_ID,
    RAW_FIN_SUBDIV.RPT_GRP1 AS RPT_GRP1,
    RAW_FIN_SUBDIV.RPT_GRP2 AS RPT_GRP2,
    RAW_FIN_SUBDIV.RPT_GRP3 AS RPT_GRP3,
    RAW_FIN_SUBDIV.RPT_GRP4 AS RPT_GRP4,
    RAW_FIN_SUBDIV.RPT_GRP5 AS RPT_GRP5,
    RAW_FIN_SUBDIV.RPT_GRP6 AS RPT_GRP6,
    RAW_FIN_SUBDIV.RPT_GRP7 AS RPT_GRP7,
    RAW_FIN_SUBDIV.RPT_GRP8 AS RPT_GRP8,
    RAW_FIN_SUBDIV.RPT_GRP9 AS RPT_GRP9,
    RAW_FIN_SUBDIV.RPT_GRP10 AS RPT_GRP10,
    RAW_FIN_SUBDIV.RPT_GRP11_C AS RPT_GRP11_C,
    RAW_FIN_SUBDIV.RPT_GRP12_C AS RPT_GRP12_C,
    RAW_FIN_SUBDIV.RPT_GRP13_C AS RPT_GRP13_C,
    RAW_FIN_SUBDIV.RPT_GRP14_C AS RPT_GRP14_C,
    RAW_FIN_SUBDIV.RPT_GRP15_C AS RPT_GRP15_C,
    RAW_FIN_SUBDIV.RPT_GRP16_C AS RPT_GRP16_C,
    RAW_FIN_SUBDIV.RPT_GRP17_C AS RPT_GRP17_C,
    RAW_FIN_SUBDIV.RPT_GRP18_C AS RPT_GRP18_C,
    RAW_FIN_SUBDIV.RPT_GRP19_C AS RPT_GRP19_C,
    RAW_FIN_SUBDIV.RPT_GRP20_C AS RPT_GRP20_C,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_FIN_SUBDIV") }} RAW_FIN_SUBDIV
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_FIN_SUBDIV.FIN_SUBDIV_ID) = lower(C.FIN_SUBDIV_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        