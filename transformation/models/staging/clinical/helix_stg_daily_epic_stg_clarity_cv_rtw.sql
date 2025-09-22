
--Model to load incremental data from STG_CLARITY_CV_RTW

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CV_RTW',
    unique_key='CLAIM_NUMBER',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_workers_comp', 'RAW_WORKERS_COMP_FOJP_MONTEFIORE_RTW'),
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
    RAW_CLARITY_CV_RTW.RECTYPE AS RECTYPE,
    RAW_CLARITY_CV_RTW.CLAIM_NUMBER AS CLAIM_NUMBER,
    RAW_CLARITY_CV_RTW.SURGERY_DATE AS SURGERY_DATE,
    RAW_CLARITY_CV_RTW.BENEFIT_STATUS AS BENEFIT_STATUS,
    RAW_CLARITY_CV_RTW.RTW_TYPE AS RTW_TYPE,
    RAW_CLARITY_CV_RTW.ESTIMATE_RTW_DATE AS ESTIMATE_RTW_DATE,
    RAW_CLARITY_CV_RTW.PHYSICIAN_RTW_DATE AS PHYSICIAN_RTW_DATE,
    RAW_CLARITY_CV_RTW.RTW_STATUS_DATE AS RTW_STATUS_DATE,
    RAW_CLARITY_CV_RTW.NEXT_PHYSICIAN_DATE AS NEXT_PHYSICIAN_DATE,
    RAW_CLARITY_CV_RTW.EMPLOYER_ALLOWED_DATE AS EMPLOYER_ALLOWED_DATE,
    RAW_CLARITY_CV_RTW.PHYSICAL_DEMAND_LEVEL AS PHYSICAL_DEMAND_LEVEL,
    RAW_CLARITY_CV_RTW.JOB_DESCRIPTION_OBTAINED AS JOB_DESCRIPTION_OBTAINED,
    RAW_CLARITY_CV_RTW.MOST_RECENT_RTW_UPDATE AS MOST_RECENT_RTW_UPDATE,
    RAW_CLARITY_CV_RTW.MMI_PERMANENT_JOB_ACCOMODATIONS AS MMI_PERMANENT_JOB_ACCOMODATIONS,
    RAW_CLARITY_CV_RTW.MMI_PERMANENT_WORK_RESTRICTIONS AS MMI_PERMANENT_WORK_RESTRICTIONS,
    RAW_CLARITY_CV_RTW.DIAGNOSIS AS DIAGNOSIS,
    RAW_CLARITY_CV_RTW.NEXT_SCHEDULED_APPOINTMENT AS NEXT_SCHEDULED_APPOINTMENT,
    RAW_CLARITY_CV_RTW.FILLER AS FILLER,
    RAW_CLARITY_CV_RTW.RTW_CATEGORY AS RTW_CATEGORY,
    RAW_CLARITY_CV_RTW.RTW_SUB_CATEGORY AS RTW_SUB_CATEGORY,
    RAW_CLARITY_CV_RTW.RTW_ID AS RTW_ID,
    RAW_CLARITY_CV_RTW.FILLER AS FILLER1,
    'EPIC' AS DATA_SOURCE_NAME,
    sysdate() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_workers_comp", "RAW_WORKERS_COMP_FOJP_MONTEFIORE_RTW") }} RAW_CLARITY_CV_RTW
    

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        