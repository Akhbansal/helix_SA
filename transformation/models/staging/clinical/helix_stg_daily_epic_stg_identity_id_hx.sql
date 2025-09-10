
--Model to load incremental data from STG_IDENTITY_ID_HX

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_IDENTITY_ID_HX',
    unique_key=['PAT_ID','LINE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_IDENTITY_ID_HX'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}",
    "TRUNCATE TABLE {{ this }}"],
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
    RAW_IDENTITY_ID_HX.PAT_ID AS PAT_ID,
    RAW_IDENTITY_ID_HX.LINE AS LINE,
    RAW_IDENTITY_ID_HX.ID_HX AS ID_HX,
    RAW_IDENTITY_ID_HX.ID_CHG_DATE AS ID_CHG_DATE,
    RAW_IDENTITY_ID_HX.ID_TYPE_HX AS ID_TYPE_HX,
    RAW_IDENTITY_ID_HX.ID_CHG_USER_ID AS ID_CHG_USER_ID,
    RAW_IDENTITY_ID_HX.ID_CHG_TYPE_C AS ID_CHG_TYPE_C,
    RAW_IDENTITY_ID_HX.IDENTITY_NEW_ID AS IDENTITY_NEW_ID,
    RAW_IDENTITY_ID_HX.OLD_PAT_ID AS OLD_PAT_ID,
    RAW_IDENTITY_ID_HX.FROM_DATE AS FROM_DATE,
    RAW_IDENTITY_ID_HX.TO_DATE AS TO_DATE,
    RAW_IDENTITY_ID_HX.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_IDENTITY_ID_HX.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_IDENTITY_ID_HX.EPI_HX_UNMERGE_ID AS EPI_HX_UNMERGE_ID,
    RAW_IDENTITY_ID_HX.ID_HX_VALID_C AS ID_HX_VALID_C,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_IDENTITY_ID_HX.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
     {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
 {{ source("helix_analytics_de_proj_raw", "RAW_IDENTITY_ID_HX") }}  RAW_IDENTITY_ID_HX
 
    WHERE 
{% if is_incremental() %}
      {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}