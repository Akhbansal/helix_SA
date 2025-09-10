
--Model to load incremental data from STG_FPG_CARTS_ALLOCATION

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_FPG_CARTS_ALLOCATION',
    unique_key='LAST_MODIFIED_DATE',
    pre_hook=["{{ get_materialization() }}",
		"{{update_pre_data_load_task_run_stats(
			source('helix_analytics_de_proj_raw', 'RAW_FPG_CARTS_ALLOCATION'),
			this,
			var('batch_name'),
			model.original_file_path,
			''
		)}}","{{ set_query_tagging() }}", "TRUNCATE TABLE IF EXISTS {{ this }}"],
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
    RAW_FPG_CARTS_ALLOCATION.DEPARTMENT_GROUP_ID AS DEPARTMENT_GROUP_ID,
    RAW_FPG_CARTS_ALLOCATION.FPG_CARTS_ALLOCATION_KEY AS FPG_CARTS_ALLOCATION_KEY,
    RAW_FPG_CARTS_ALLOCATION.YEAR_MONTH AS YEAR_MONTH,
    RAW_FPG_CARTS_ALLOCATION.DEPARTMENT_NAME AS DEPARTMENT_NAME,
    RAW_FPG_CARTS_ALLOCATION.DEPARTMENT_ID AS DEPARTMENT_ID,
    RAW_FPG_CARTS_ALLOCATION.SUBSPECIALTY_NAME AS SUBSPECIALTY_NAME,
    RAW_FPG_CARTS_ALLOCATION.SUBSPECIALTY_ID AS SUBSPECIALTY_ID,
    RAW_FPG_CARTS_ALLOCATION.PHYSICIAN_NAME AS PHYSICIAN_NAME,
    RAW_FPG_CARTS_ALLOCATION.EZID AS EZID,
    RAW_FPG_CARTS_ALLOCATION.EPIC_PROVIDER_ID AS EPIC_PROVIDER_ID,
    RAW_FPG_CARTS_ALLOCATION.PROVIDER_KEY AS PROVIDER_KEY,
    RAW_FPG_CARTS_ALLOCATION.INPATIENT_CFTE_TIME AS INPATIENT_CFTE_TIME,
    RAW_FPG_CARTS_ALLOCATION.OUTPATIENT_CFTE_TIME AS OUTPATIENT_CFTE_TIME,
    RAW_FPG_CARTS_ALLOCATION.OR_PROCEDURE_FTE_TIME AS OR_PROCEDURE_FTE_TIME,
    RAW_FPG_CARTS_ALLOCATION.OTHER_CFTE AS OTHER_CFTE,
    RAW_FPG_CARTS_ALLOCATION.CFTE_TOTAL AS CFTE_TOTAL,
    RAW_FPG_CARTS_ALLOCATION.CLINICAL_ADMINISTRATION AS CLINICAL_ADMINISTRATION,
    RAW_FPG_CARTS_ALLOCATION.HEALTH_SYS_ADMINISTRATION AS HEALTH_SYS_ADMINISTRATION,
    RAW_FPG_CARTS_ALLOCATION.RESEARCH AS RESEARCH,
    RAW_FPG_CARTS_ALLOCATION.TEACHING AS TEACHING,
    RAW_FPG_CARTS_ALLOCATION.STRATEGIC_CLINICAL AS STRATEGIC_CLINICAL,
    RAW_FPG_CARTS_ALLOCATION.STRATEGIC_NON_CLINICAL AS STRATEGIC_NON_CLINICAL,
    RAW_FPG_CARTS_ALLOCATION.NON_CFTE_TOTAL AS NON_CFTE_TOTAL,
    RAW_FPG_CARTS_ALLOCATION.FTE_TOTAL AS FTE_TOTAL,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_FPG_CARTS_ALLOCATION") }} RAW_FPG_CARTS_ALLOCATION

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	