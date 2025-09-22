
--Model to load incremental data from STG_CLARITY_CV_RTWORKSTATUS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CV_RTWORKSTATUS',
    unique_key=['CNRLINK','WORKSTATUSID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_workers_comp', 'RAW_WORKERS_COMP_FOJP_MONTEFIORE_RTWWORKSTATUS'),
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
    RAW_CV_RTWWORKSTATUS.RECTYPE AS RECTYPE,
    RAW_CV_RTWWORKSTATUS.CNRLINK AS CNRLINK,
    RAW_CV_RTWWORKSTATUS.RTW_ID AS RTW_ID,
    RAW_CV_RTWWORKSTATUS.WORKSTATUSID AS WORKSTATUSID,
    RAW_CV_RTWWORKSTATUS.WORKSTATUSDESCRIPTION AS WORKSTATUSDESCRIPTION,
    RAW_CV_RTWWORKSTATUS.WORKSTATUS_EFFECTIVEDATE AS WORKSTATUS_EFFECTIVEDATE,
    RAW_CV_RTWWORKSTATUS.WORKSTATUS_ENDDATE AS WORKSTATUS_ENDDATE,
    RAW_CV_RTWWORKSTATUS.WORKSTATUS_LASTDAYWORKED AS WORKSTATUS_LASTDAYWORKED,
    RAW_CV_RTWWORKSTATUS.WORKSTATUS_COMMENT AS WORKSTATUS_COMMENT,
    RAW_CV_RTWWORKSTATUS.WORKSTATUS_DELETEDFLAG AS WORKSTATUS_DELETEDFLAG,
    RAW_CV_RTWWORKSTATUS.WORKSTATUS_DELETEDDATE AS WORKSTATUS_DELETEDDATE,
    RAW_CV_RTWWORKSTATUS.FILLER AS FILLER,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_workers_comp", "RAW_WORKERS_COMP_FOJP_MONTEFIORE_RTWWORKSTATUS") }} RAW_CV_RTWWORKSTATUS
    

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        