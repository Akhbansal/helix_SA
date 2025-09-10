
--Model to load incremental data from FACT_RETURN_TO_WORK_RESTRICTION

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_RETURN_TO_WORK_RESTRICTION',
    unique_key=['RESTRICTION_ID','CLAIM_NUMBER'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_CV_RTWRESTRICTIONS'),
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
 COALESCE(
            (SELECT MAX(RTW_RESTRICTION_ID_SK)
            FROM {{ source('helix_analytics_de_proj_cdw','FACT_RETURN_TO_WORK_RESTRICTION')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY RESTRICTIONID,CLAIM_NUMBER) AS RTW_RESTRICTION_ID_SK,
      STG_CLARITY_CV_RTWRESTRICTIONS.RECTYPE AS RECORD_TYPE,
    STG_CLARITY_CV_RTWRESTRICTIONS.CLAIM_NUMBER AS CLAIM_NUMBER,
    STG_CLARITY_CV_RTWRESTRICTIONS.WORK_ACTIVITY_DESCRIPTION AS WORK_ACTIVITY_DESCRIPTION,
    STG_CLARITY_CV_RTWRESTRICTIONS.WORK_STATUS AS WORK_STATUS,
    STG_CLARITY_CV_RTWRESTRICTIONS.EFFECTIVE_DATE AS EFFECTIVE_DATE,
    STG_CLARITY_CV_RTWRESTRICTIONS.RESTRICTION_NOTES AS RESTRICTION_NOTES,
    STG_CLARITY_CV_RTWRESTRICTIONS.MODIFIED_DATE AS MODIFIED_DATE,
    STG_CLARITY_CV_RTWRESTRICTIONS.RTW_ID AS RTW_ID,
    STG_CLARITY_CV_RTWRESTRICTIONS.RESTRICTIONID AS RESTRICTION_ID,
    STG_CLARITY_CV_RTWRESTRICTIONS.RESTRICTION_DELETEDFLAG AS RESTRICTION_DELETED_FLAG,
    STG_CLARITY_CV_RTWRESTRICTIONS.RESTRICTION_DELETEDDATE AS RESTRICTION_DELETED_DATE,
    STG_CLARITY_CV_RTWRESTRICTIONS.RESTRICTION_STATUS_CODE AS RESTRICTION_STATUS_CD,
    STG_CLARITY_CV_RTWRESTRICTIONS.RESTRICTION_STATUS_DATE AS RESTRICTION_STATUS_DATE,
    STG_CLARITY_CV_RTWRESTRICTIONS.FILLER AS FILLER,
    'EPIC' AS DATA_SOURCE_NAME ,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_cv_rtwrestrictions") }} STG_CLARITY_CV_RTWRESTRICTIONS
    

{% if is_incremental() %}
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        