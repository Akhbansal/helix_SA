
--Model to load incremental data from FACT_RETURN_TO_WORK_WORK_STATUS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_RETURN_TO_WORK_WORK_STATUS',
    unique_key=['CLAIM_NUMBER', 'WORK_STATUS_ID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_CV_RTWORKSTATUS'),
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
    COALESCE(
                (SELECT MAX(RTW_WORK_STATUS_ID_SK)
                FROM {{ source('helix_analytics_de_proj_cdw','FACT_RETURN_TO_WORK_WORK_STATUS')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY STG_CLARITY_CV_RTWORKSTATUS.CNRLINK, STG_CLARITY_CV_RTWORKSTATUS.WORKSTATUSID) AS RTW_WORK_STATUS_ID_SK,
    STG_CLARITY_CV_RTWORKSTATUS.RECTYPE AS RECORD_TYPE,
    STG_CLARITY_CV_RTWORKSTATUS.CNRLINK AS CLAIM_NUMBER,
    STG_CLARITY_CV_RTWORKSTATUS.RTW_ID AS RTW_ID,
    STG_CLARITY_CV_RTWORKSTATUS.WORKSTATUSID AS WORK_STATUS_ID,
    STG_CLARITY_CV_RTWORKSTATUS.WORKSTATUSDESCRIPTION AS WORK_STATUS_DESCRIPTION,
    STG_CLARITY_CV_RTWORKSTATUS.WORKSTATUS_EFFECTIVEDATE AS WORK_STATUS_EFFECTIVE_DATE,
    STG_CLARITY_CV_RTWORKSTATUS.WORKSTATUS_ENDDATE AS WORK_STATUS_END_DATE,
    STG_CLARITY_CV_RTWORKSTATUS.WORKSTATUS_LASTDAYWORKED AS WORK_STATUS_LAST_DAY_WORKED,
    STG_CLARITY_CV_RTWORKSTATUS.WORKSTATUS_COMMENT AS WORK_STATUS_COMMENT,
    STG_CLARITY_CV_RTWORKSTATUS.WORKSTATUS_DELETEDFLAG AS WORK_STATUS_DELETED_FLAG,
    STG_CLARITY_CV_RTWORKSTATUS.WORKSTATUS_DELETEDDATE AS WORK_STATUS_DELETED_DATE,
    STG_CLARITY_CV_RTWORKSTATUS.FILLER AS FILLER,
    'EPIC' AS DATA_SOURCE_NAME,
    sysdate() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_cv_rtworkstatus") }} STG_CLARITY_CV_RTWORKSTATUS
    

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        