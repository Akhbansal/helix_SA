--Model to load incremental data from STG_FF_FPG_CARTS
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_FF_FPG_CARTS',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_access', 'RAW_FF_FPG_CARTS'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}","TRUNCATE TABLE IF EXISTS {{ this }}"],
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
    LTRIM(RTRIM(YYYYMM))::NUMBER AS YEAR_MONTH,
    LTRIM(RTRIM("Group ID"))::NUMBER AS GROUP_ID,
    UPPER(LTRIM(RTRIM("Department Name"))) AS DEPARTMENT_NAME,
    LTRIM(RTRIM("Department ID"))::NUMBER AS DEPARTMENT_ID,
    UPPER(LTRIM(RTRIM("Physician Name"))) AS PHYSICIAN_NAME,
    LTRIM(RTRIM(EZID)) AS EZID,
    LTRIM(RTRIM("Epic Provider ID")) AS EPIC_PROVIDER_ID,
    IFF("Inpatient cFTE Time" IS NULL, 0, "Inpatient cFTE Time"::NUMBER) AS INPATIENT_CFTE_TIME,
    IFF("Outpatient cFTE Time" IS NULL, 0, "Outpatient cFTE Time"::NUMBER) AS OUTPATIENT_CFTE_TIME,
    IFF("OR / Procedure FTE Time" IS NULL, 0, "OR / Procedure FTE Time"::NUMBER) AS OR_PROCEDURE_FTE_TIME,
    IFF("Other cFTE" IS NULL, 0, "Other cFTE"::NUMBER) AS OTHER_CFTE,
    IFF("cFTE Total" IS NULL, 0, "cFTE Total"::NUMBER) AS CFTE_TOTAL,
    IFF("Clinical Administration" IS NULL, 0, "Clinical Administration"::NUMBER) AS CLINICAL_ADMINISTRATION,
    IFF("Health Sys Administration" IS NULL, 0, "Health Sys Administration"::NUMBER) AS HEALTH_SYS_ADMINISTRATION,
    IFF("Research" IS NULL, 0, "Research"::NUMBER) AS RESEARCH,
    IFF("Teaching" IS NULL, 0, "Teaching"::NUMBER) AS TEACHING,
    IFF("Strategic Clinical" IS NULL, 0, "Strategic Clinical"::NUMBER) AS STRATEGIC_CLINICAL,
    IFF("Strategic Non-Clinical" IS NULL, 0, "Strategic Non-Clinical"::NUMBER) AS STRATEGIC_NON_CLINICAL,
    IFF("Non Cfte Total" IS NULL, 0, "Non Cfte Total"::NUMBER) AS NON_CFTE_TOTAL,
    IFF("FTE Total" IS NULL, 0, "FTE Total"::NUMBER) AS FTE_TOTAL,
    'EPIC' AS DATA_SOURCE_NAME,
    CURRENT_TIMESTAMP() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_proj_raw_access", "RAW_FF_FPG_CARTS") }} RAW_FF_FPG_CARTS

{% if is_incremental() %}
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}