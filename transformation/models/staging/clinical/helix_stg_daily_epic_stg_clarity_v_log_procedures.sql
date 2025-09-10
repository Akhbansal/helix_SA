
--Model to load incremental data from STG_CLARITY_V_LOG_PROCEDURES

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_V_LOG_PROCEDURES',
    unique_key='LOG_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_V_LOG_PROCEDURES'),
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
    RAW_V_LOG_PROCEDURES.LOG_ID AS LOG_ID,
    RAW_V_LOG_PROCEDURES.CASE_ID AS CASE_ID,
    RAW_V_LOG_PROCEDURES.PROCEDURE_ID AS PROCEDURE_ID,
    RAW_V_LOG_PROCEDURES.PROCEDURE_NM AS PROCEDURE_NM,
    RAW_V_LOG_PROCEDURES.PROCEDURE_NM_WID AS PROCEDURE_NM_WID,
    RAW_V_LOG_PROCEDURES.PROCEDURE_DISPLAY_NM AS PROCEDURE_DISPLAY_NM,
    RAW_V_LOG_PROCEDURES.PRIMARY_CODE_PROC_ID AS PRIMARY_CODE_PROC_ID,
    -- RAW_V_LOG_PROCEDURES.SCHEDULED_YN AS SCHEDULED_YN,
    -- RAW_V_LOG_PROCEDURES.PERFORMED_YN AS PERFORMED_YN,
    NULL as SCHEDULED_YN,
    NULL as PERFORMED_YN,
    RAW_V_LOG_PROCEDURES.PANEL AS PANEL,
    RAW_V_LOG_PROCEDURES.PANEL_SERVICE_C AS PANEL_SERVICE_C,
    RAW_V_LOG_PROCEDURES.PANEL_SERVICE_NM AS PANEL_SERVICE_NM,
    RAW_V_LOG_PROCEDURES.PANEL_PRIMARY_PHYSICIAN_ID AS PANEL_PRIMARY_PHYSICIAN_ID,
    RAW_V_LOG_PROCEDURES.PANEL_PRIMARY_PHYSICIAN_NM AS PANEL_PRIMARY_PHYSICIAN_NM,
    RAW_V_LOG_PROCEDURES.PANEL_PRIMARY_PHYSICIAN_NM_WID AS PANEL_PRIMARY_PHYSICIAN_NM_WID,
    RAW_V_LOG_PROCEDURES.PANEL_PRIMARY_PHYSICIAN_CRED AS PANEL_PRIMARY_PHYSICIAN_CRED,
    RAW_V_LOG_PROCEDURES.LATERALITY_C AS LATERALITY_C,
    RAW_V_LOG_PROCEDURES.LATERALITY_NM AS LATERALITY_NM,
    RAW_V_LOG_PROCEDURES.OPERATING_REGION_C AS OPERATING_REGION_C,
    RAW_V_LOG_PROCEDURES.OPERATING_REGION_NM AS OPERATING_REGION_NM,
    RAW_V_LOG_PROCEDURES.WOUND_CLASS_C AS WOUND_CLASS_C,
    RAW_V_LOG_PROCEDURES.WOUND_CLASS_NM AS WOUND_CLASS_NM,
    RAW_V_LOG_PROCEDURES.APPROACH_C AS APPROACH_C,
    RAW_V_LOG_PROCEDURES.APPROACH_NM AS APPROACH_NM,
    -- RAW_V_LOG_PROCEDURES.POSSIBLE_PROC_YN AS POSSIBLE_PROC_YN,
    NULL as POSSIBLE_PROC_YN,
    RAW_V_LOG_PROCEDURES.CCS_PROC_GROUPER_ID AS CCS_PROC_GROUPER_ID,
    RAW_V_LOG_PROCEDURES.CCS_PROC_GROUPER_NM AS CCS_PROC_GROUPER_NM,
    -- RAW_V_LOG_PROCEDURES.MULTIPLE_CODE_YN AS MULTIPLE_CODE_YN,
    NULL as MULTIPLE_CODE_YN,
    RAW_V_LOG_PROCEDURES.ADDL_INFO_OPE_ID AS ADDL_INFO_OPE_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    CURRENT_TIMESTAMP AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_V_LOG_PROCEDURES") }} RAW_V_LOG_PROCEDURES
    
{% if is_incremental() %}
    -- WHERE RAW_V_LOG_PROCEDURES.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_V_LOG_PROCEDURES.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        