
--Model to load incremental data from STG_CLARITY_CV_RTWRESTRICTIONS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CV_RTWRESTRICTIONS',
    unique_key=['RESTRICTIONID','CLAIM_NUMBER'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_workers_comp', 'RAW_WORKERS_COMP_FOJP_MONTEFIORE_RTWRESTRICTION'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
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
    RAW_CV_RTWRESTRICTIONS.RECTYPE AS RECTYPE,
    RAW_CV_RTWRESTRICTIONS.CLAIM_NUMBER AS CLAIM_NUMBER,
    RAW_CV_RTWRESTRICTIONS.WORK_ACTIVITY_DESCRIPTION AS WORK_ACTIVITY_DESCRIPTION,
    RAW_CV_RTWRESTRICTIONS.WORK_STATUS AS WORK_STATUS,
    RAW_CV_RTWRESTRICTIONS.EFFECTIVE_DATE AS EFFECTIVE_DATE,
    RAW_CV_RTWRESTRICTIONS.RESTRICTION_NOTES AS RESTRICTION_NOTES,
    RAW_CV_RTWRESTRICTIONS.MODIFIED_DATE AS MODIFIED_DATE,
    RAW_CV_RTWRESTRICTIONS.RTW_ID AS RTW_ID,
    RAW_CV_RTWRESTRICTIONS.RESTRICTIONID AS RESTRICTIONID,
    RAW_CV_RTWRESTRICTIONS.RESTRICTION_DELETEDFLAG AS RESTRICTION_DELETEDFLAG,
    RAW_CV_RTWRESTRICTIONS.RESTRICTION_DELETEDDATE AS RESTRICTION_DELETEDDATE,
    RAW_CV_RTWRESTRICTIONS.RESTRICTION_STATUS_CODE AS RESTRICTION_STATUS_CODE,
    RAW_CV_RTWRESTRICTIONS.RESTRICTION_STATUS_DATE AS RESTRICTION_STATUS_DATE,
    RAW_CV_RTWRESTRICTIONS.FILLER AS FILLER,
    'EPIC' AS DATA_SOURCE_NAME,
 
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_workers_comp", "RAW_WORKERS_COMP_FOJP_MONTEFIORE_RTWRESTRICTION") }} RAW_CV_RTWRESTRICTIONS
    

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        