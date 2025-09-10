
--Model to load incremental data from STG_CLARITY_TEAM_ASSIGNED_PTHLGY_RSLT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_TEAM_ASSIGNED_PTHLGY_RSLT',
    unique_key='MRN',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS'),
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
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.MRN AS MRN,
    COALESCE(
            (SELECT MAX(TEAM_ASSIGNED_PTHLGY_RSLT_ID) 
            FROM {{ source('helix_analytics_de_proj_stg','STG_CLARITY_TEAM_ASSIGNED_PTHLGY_RSLT')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY MRN) AS TEAM_ASSIGNED_PTHLGY_RSLT_ID,
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.REPORT_TAB AS REPORT_TAB,
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.PRMRY_KEY AS PRMRY_KEY,
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.PAT_SEX AS PAT_SEX,
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.RSLT_VERIFIED_DATE AS RSLT_VERIFIED_DATE,
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.CLLCTN_DATE AS CLLCTN_DATE,
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.CMPNNT_RSLT_TYPE_DESC AS CMPNNT_RSLT_TYPE_DESC,
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.SPCMN_PRTCL AS SPCMN_PRTCL,
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.CASE_NAME AS CASE_NAME,
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.CANCER_OCCRRNC_TYPE_KEY AS CANCER_INTRDSCPLNRY_TEAM_KEY,
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.CANCER_INTRDSCPLNRY_TEAM_KEY AS CANCER_OCCRRNC_TYPE_KEY,
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.OVRLPPNG_CANCER_FLAG AS OVRLPPNG_CANCER_FLAG,
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.RSLT_IGNORE_FLAG AS RSLT_IGNORE_FLAG,
    CURRENT_TIMESTAMP AS FILE_DATE,
    'N' AS PROCESS_FLAG,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
     {{ source('helix_analytics_de_proj_raw','RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS') }} RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS

{% if is_incremental() %}
    WHERE RAW_TEAM_ASSIGNMENT_NEW_NON_ACTIVE_PATIENTS.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_TEAM_ASSIGNED_PTHLGY_RSLT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        