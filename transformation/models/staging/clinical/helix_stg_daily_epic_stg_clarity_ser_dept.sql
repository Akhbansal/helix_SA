
--Model to load incremental data from STG_CLARITY_SER_DEPT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_SER_DEPT',
    unique_key=['PROV_ID','LINE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_SER_DEPT'),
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
    RAW_CLARITY_SER_DEPT.PROV_ID AS PROV_ID,
    RAW_CLARITY_SER_DEPT.LINE AS LINE,
    RAW_CLARITY_SER_DEPT.DEPARTMENT_ID AS DEPARTMENT_ID,
    RAW_CLARITY_SER_DEPT.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_CLARITY_SER_DEPT.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_CLARITY_SER_DEPT.INACT_CAD_DEPT_YN AS INACT_CAD_DEPT_YN,
    RAW_CLARITY_SER_DEPT.OUTLOOK_DEPT_YN AS OUTLOOK_DEPT_YN,
    RAW_CLARITY_SER_DEPT.SUBGROUP_C AS SUBGROUP_C,
    RAW_CLARITY_SER_DEPT.TEAM_SUBGROUP_ID AS TEAM_SUBGROUP_ID,
    RAW_CLARITY_SER_DEPT.DEPT_VT_LMT_DEPT_YN AS DEPT_VT_LMT_DEPT_YN,
    RAW_CLARITY_SER_DEPT.PUBLISH_SLOTS_YN AS PUBLISH_SLOTS_YN,
    RAW_CLARITY_SER_DEPT.PUBLISH_CLINICIAN_C AS PUBLISH_CLINICIAN_C,
    RAW_CLARITY_SER_DEPT.DFLT_ACCT_CLASS_C AS DFLT_ACCT_CLASS_C,
    RAW_CLARITY_SER_DEPT.DEFAULT_ARRIVAL_PAT_LOC_ID AS DEFAULT_ARRIVAL_PAT_LOC_ID,
    RAW_CLARITY_SER_DEPT.REMOVE_UNAVAIL_DAYS AS REMOVE_UNAVAIL_DAYS,
    RAW_CLARITY_SER_DEPT.EXCLUDE_UTIL_OVERRIDE_C AS EXCLUDE_UTIL_OVERRIDE_C,
    RAW_CLARITY_SER_DEPT.TAKE_NEW_PAT_DEPT_YN AS TAKE_NEW_PAT_DEPT_YN,
    RAW_CLARITY_SER_DEPT.ACTIVE_UNTIL_DATE AS ACTIVE_UNTIL_DATE,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_SER_DEPT.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_SER_DEPT") }} RAW_CLARITY_SER_DEPT
    
{% if is_incremental() %}
    Where RAW_CLARITY_SER_DEPT.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_SER_DEPT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        