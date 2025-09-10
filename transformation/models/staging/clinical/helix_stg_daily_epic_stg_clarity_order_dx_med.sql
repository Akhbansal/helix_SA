
--Model to load incremental data from STG_CLARITY_ORDER_DX_MED

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_ORDER_DX_MED',
    unique_key='ORDER_MED_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_ORDER_DX_MED'),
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
    RAW_ORDER_DX_MED.ORDER_MED_ID AS ORDER_MED_ID,
    RAW_ORDER_DX_MED.LINE AS LINE,
    RAW_ORDER_DX_MED.PAT_ID AS PAT_ID,
    RAW_ORDER_DX_MED.PAT_ENC_DATE_REAL AS PAT_ENC_DATE_REAL,
    RAW_ORDER_DX_MED.PAT_ENC_CSN_ID AS PAT_ENC_CSN_ID,
    RAW_ORDER_DX_MED.DX_ID AS DX_ID,
    RAW_ORDER_DX_MED.ICD9_CODE AS ICD9_CODE,
    RAW_ORDER_DX_MED.DX_QUALIFIER_C AS DX_QUALIFIER_C,
    RAW_ORDER_DX_MED.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_ORDER_DX_MED.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_ORDER_DX_MED.DX_CHRONIC_YN AS DX_CHRONIC_YN,
    RAW_ORDER_DX_MED.ENC_ICD_CODE AS ENC_ICD_CODE,
    RAW_ORDER_DX_MED.COMMENTS AS COMMENTS,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_ORDER_DX_MED.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_ORDER_DX_MED") }} RAW_ORDER_DX_MED
    

{% if is_incremental() %}
    WHERE RAW_ORDER_DX_MED.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_ORDER_DX_MED.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        