
--Model to load incremental data from STG_CLARITY_CDW_FIN_DEPARTMENT_GROUPER_CUSTOM

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CDW_FIN_DEPARTMENT_GROUPER_CUSTOM',
    unique_key='DEPARTMENT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_caboodle', 'RAW_PS_CLINICAL_DEPARTMENT_GROUPER'),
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
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.DEPARTMENT_ID AS DEPARTMENT_ID,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.DEPARTMENT_ID1 AS DEPARTMENT_ID1,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.REVISED_DEPARTMENT_NAME AS REVISED_DEPARTMENT_NAME,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.RETIRED_DIFFERENT_FORMAT AS RETIRED_DIFFERENT_FORMAT,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.CLINICAL_DEPT_GROUPER_LEVEL_1 AS CLINICAL_DEPT_GROUPER_LEVEL_1,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.CLINICAL_DEPT_GROUPER_LEVEL_2 AS CLINICAL_DEPT_GROUPER_LEVEL_2,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.WEEKLY_OPERATIONS_REPORT_NAME AS WEEKLY_OPERATIONS_REPORT_NAME,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.WEEKLY_OPERATIONS_REPORT_EXCLUSIONS AS WEEKLY_OPERATIONS_REPORT_EXCLUSIONS,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.FACULTY_PRACTICE AS FACULTY_PRACTICE,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.OLD_CROSSWALK AS OLD_CROSSWALK,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.VISIT_TYPE_EXCLUSIONS AS VISIT_TYPE_EXCLUSIONS,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.MONTHLY_CHARGE_REVIEW AS MONTHLY_CHARGE_REVIEW,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.DEPARTMENT_SPECIALTY AS DEPARTMENT_SPECIALTY,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.FPG AS FPG,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.PAC_DEPARTMENT_GROUPER AS PAC_DEPARTMENT_GROUPER,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.CLINICAL_DEPT_L1_PARENT AS CLINICAL_DEPT_L1_PARENT,
    RAW_PS_CLINICAL_DEPARTMENT_GROUPER.WEEKLY_OPERATIONS_PARENT AS WEEKLY_OPERATIONS_PARENT,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_caboodle", "RAW_PS_CLINICAL_DEPARTMENT_GROUPER") }} RAW_PS_CLINICAL_DEPARTMENT_GROUPER
    

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        