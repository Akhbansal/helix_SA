
--Model to load incremental data from STG_CLARITY_PAT_PCP

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PAT_PCP',
    unique_key=['PAT_ID','LINE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_PAT_PCP'),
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
    RAW_CLARITY_PAT_PCP.PAT_ID AS PAT_ID,
    RAW_CLARITY_PAT_PCP.LINE AS LINE,
    RAW_CLARITY_PAT_PCP.CHANGE_DATE AS CHANGE_DATE,
    RAW_CLARITY_PAT_PCP.PCP_PROV_ID AS PCP_PROV_ID,
    RAW_CLARITY_PAT_PCP.EFF_DATE AS EFF_DATE,
    RAW_CLARITY_PAT_PCP.TERM_DATE AS TERM_DATE,
    RAW_CLARITY_PAT_PCP.USER_ID AS USER_ID,
    RAW_CLARITY_PAT_PCP.CHANGE_REQ_BY_C AS CHANGE_REQ_BY_C,
    RAW_CLARITY_PAT_PCP.SWITCH_REASON_C AS SWITCH_REASON_C,
    RAW_CLARITY_PAT_PCP.PCP_TYPE_C AS PCP_TYPE_C,
    RAW_CLARITY_PAT_PCP.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_CLARITY_PAT_PCP.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_CLARITY_PAT_PCP.DELETED_YN AS DELETED_YN,
    RAW_CLARITY_PAT_PCP.SPECIALTY_C AS SPECIALTY_C,
    RAW_CLARITY_PAT_PCP.RESULTS_C AS RESULTS_C,
    RAW_CLARITY_PAT_PCP.ADMIT_NOTIFY_YN AS ADMIT_NOTIFY_YN,
    RAW_CLARITY_PAT_PCP.PCP_MESSAGE_YN AS PCP_MESSAGE_YN,
    RAW_CLARITY_PAT_PCP.RELATIONSHIP_C AS RELATIONSHIP_C,
    RAW_CLARITY_PAT_PCP.OTHER_NAME AS OTHER_NAME,
    RAW_CLARITY_PAT_PCP.OTHER_ADDRESS AS OTHER_ADDRESS,
    RAW_CLARITY_PAT_PCP.OTHER_PHONE AS OTHER_PHONE,
    RAW_CLARITY_PAT_PCP.OTHER_PAGER AS OTHER_PAGER,
    RAW_CLARITY_PAT_PCP.OTHER_FAX AS OTHER_FAX,
    RAW_CLARITY_PAT_PCP.OTHER_EMAIL AS OTHER_EMAIL,
    RAW_CLARITY_PAT_PCP.PCP_HX_COMMENTS AS PCP_HX_COMMENTS,
    RAW_CLARITY_PAT_PCP.PCP_ADDRESS_ID AS PCP_ADDRESS_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_PAT_PCP.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_PAT_PCP") }} RAW_CLARITY_PAT_PCP
    
WHERE PCP_TYPE_C = 1
{% if is_incremental() %}
    AND RAW_CLARITY_PAT_PCP.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_PAT_PCP.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        