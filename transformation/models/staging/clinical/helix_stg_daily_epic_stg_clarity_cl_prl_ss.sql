
--Model to load incremental data from STG_CLARITY_CL_PRL_SS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CL_PRL_SS',
    unique_key='PROTOCOL_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CL_PRL_SS'),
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
    RAW_CL_PRL_SS.PROTOCOL_ID AS PROTOCOL_ID,
    RAW_CL_PRL_SS.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_CL_PRL_SS.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_CL_PRL_SS.PROTOCOL_NAME AS PROTOCOL_NAME,
    RAW_CL_PRL_SS.RECORD_STATUS_2_C AS RECORD_STATUS_2_C,
    RAW_CL_PRL_SS.SS_TYPE_C AS SS_TYPE_C,
    RAW_CL_PRL_SS.PRL_STATUS_C AS PRL_STATUS_C,
    RAW_CL_PRL_SS.PROTOCOL_TYPE_C_ID AS PROTOCOL_TYPE_C_ID,
    RAW_CL_PRL_SS.PRL_RECORD_TYPE_C AS PRL_RECORD_TYPE_C,
    RAW_CL_PRL_SS.RELEASED_CONTACT AS RELEASED_CONTACT,
    RAW_CL_PRL_SS.TEST_TO_REL_CONTACT AS TEST_TO_REL_CONTACT,
    RAW_CL_PRL_SS.ACCESS_LOGGING_YN AS ACCESS_LOGGING_YN,
    RAW_CL_PRL_SS.DENTAL_TREAT_NAME AS DENTAL_TREAT_NAME,
    RAW_CL_PRL_SS.DENT_TREAT_T_TYPE_C AS DENT_TREAT_T_TYPE_C,
    RAW_CL_PRL_SS.DENT_PARENT_PRL_ID AS DENT_PARENT_PRL_ID,
    RAW_CL_PRL_SS.DENT_VISIT_SPACING AS DENT_VISIT_SPACING,
    RAW_CL_PRL_SS.DENT_VISIT_LENGTH AS DENT_VISIT_LENGTH,
    RAW_CL_PRL_SS.DENTAL_SCHED_INST AS DENTAL_SCHED_INST,
    RAW_CL_PRL_SS.DENT_VISIT_NUM AS DENT_VISIT_NUM,
    RAW_CL_PRL_SS.BLANK_TEMPLATE_YN AS BLANK_TEMPLATE_YN,
    RAW_CL_PRL_SS.DENT_VISIT_NAME AS DENT_VISIT_NAME,
    RAW_CL_PRL_SS.AUTO_DC_ENABLE_YN AS AUTO_DC_ENABLE_YN,
    RAW_CL_PRL_SS.AUTO_DC_INACTIVITY_THRESHOLD AS AUTO_DC_INACTIVITY_THRESHOLD,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CL_PRL_SS.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CL_PRL_SS") }} RAW_CL_PRL_SS
    

{% if is_incremental() %}
    WHERE RAW_CL_PRL_SS.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_CL_PRL_SS.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        