
--Model to load incremental data from STG_CLARITY_PAT_OR_ADM_LINK

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PAT_OR_ADM_LINK',
    unique_key='PAT_ENC_CSN_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_PAT_OR_ADM_LINK'),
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
    RAW_PAT_OR_ADM_LINK.PAT_ENC_CSN_ID AS PAT_ENC_CSN_ID,
    RAW_PAT_OR_ADM_LINK.PAT_ID AS PAT_ID,
    RAW_PAT_OR_ADM_LINK.PAT_ENC_DATE_REAL AS PAT_ENC_DATE_REAL,
    RAW_PAT_OR_ADM_LINK.CM_CT_OWNER_ID AS CM_CT_OWNER_ID,
    RAW_PAT_OR_ADM_LINK.OR_LINK_CSN AS OR_LINK_CSN,
    RAW_PAT_OR_ADM_LINK.OR_LINK_INP_ID AS OR_LINK_INP_ID,
    RAW_PAT_OR_ADM_LINK.OR_SHARE_PERIOP_YN AS OR_SHARE_PERIOP_YN,
    RAW_PAT_OR_ADM_LINK.OR_SUM_BLOCKS_ID AS OR_SUM_BLOCKS_ID,
    RAW_PAT_OR_ADM_LINK.OR_SRC_VISIT_CSN AS OR_SRC_VISIT_CSN,
    RAW_PAT_OR_ADM_LINK.OR_CASELOG_ID AS OR_CASELOG_ID,
    RAW_PAT_OR_ADM_LINK.UPDATE_DATE AS UPDATE_DATE,
    RAW_PAT_OR_ADM_LINK.OR_MED_REV_HSB_ID AS OR_MED_REV_HSB_ID,
    RAW_PAT_OR_ADM_LINK.CASE_ID AS CASE_ID,
    RAW_PAT_OR_ADM_LINK.LOG_ID AS LOG_ID,
    RAW_PAT_OR_ADM_LINK.PXPASS_ID AS PXPASS_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_PAT_OR_ADM_LINK.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_PAT_OR_ADM_LINK") }} RAW_PAT_OR_ADM_LINK
    

{% if is_incremental() %}
    WHERE RAW_PAT_OR_ADM_LINK.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_PAT_OR_ADM_LINK.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        