
--Model to load incremental data from STG_IMG_DECISION_SUP

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_IMG_DECISION_SUP',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_IMG_DECISION_SUP'),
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
    RAW_IMG_DECISION_SUP.ORDER_ID AS ORDER_ID,
    RAW_IMG_DECISION_SUP.LINE AS LINE,
    RAW_IMG_DECISION_SUP.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_IMG_DECISION_SUP.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_IMG_DECISION_SUP.DECISION_SUPPORT_ID AS DECISION_SUPPORT_ID,
    RAW_IMG_DECISION_SUP.DS_SCORE_C AS DS_SCORE_C,
    RAW_IMG_DECISION_SUP.DS_SOURCE_C AS DS_SOURCE_C,
    RAW_IMG_DECISION_SUP.DS_ADHERENCE_IND_C AS DS_ADHERENCE_IND_C,
    RAW_IMG_DECISION_SUP.DS_CONSULT_UTC_DTTM AS DS_CONSULT_UTC_DTTM,
    RAW_IMG_DECISION_SUP.DS_EXCEPTION_C AS DS_EXCEPTION_C,
    RAW_IMG_DECISION_SUP.DS_COMMENT AS DS_COMMENT,
    RAW_IMG_DECISION_SUP.DS_CDSM_VENDOR_C AS DS_CDSM_VENDOR_C,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_IMG_DECISION_SUP.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_IMG_DECISION_SUP") }} RAW_IMG_DECISION_SUP
    

{% if is_incremental() %}
    WHERE RAW_IMG_DECISION_SUP.LAST_MODIFIED_DATE > (select COALESCE(max(STG_IMG_DECISION_SUP.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        