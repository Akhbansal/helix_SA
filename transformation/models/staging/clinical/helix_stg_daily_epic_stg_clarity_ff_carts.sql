
--Model to load incremental data from STG_CLARITY_FF_CARTS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_FF_CARTS',
    unique_key="EPIC_PROVIDER_ID",
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_bkp', 'FF_CARTS'),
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
    RAW_CLARITY_FF_CARTS.ADMIN_TOTAL AS ADMIN_TOTAL,
    RAW_CLARITY_FF_CARTS.CFTE_TOTAL AS CFTE_TOTAL,
    RAW_CLARITY_FF_CARTS.CLINICAL_ADMINISTRATION AS CLINICAL_ADMINISTRATION,
    RAW_CLARITY_FF_CARTS.CLINICAL_MEAC AS CLINICAL_MEAC,
    RAW_CLARITY_FF_CARTS.CLINICAL_MMG_NONPRECEPTING AS CLINICAL_MMG_NONPRECEPTING,
    RAW_CLARITY_FF_CARTS.CLINICAL_MMG_PRECEPTING AS CLINICAL_MMG_PRECEPTING,
    RAW_CLARITY_FF_CARTS.CLINICAL_OTHER AS CLINICAL_OTHER,
    RAW_CLARITY_FF_CARTS.EPIC_PROVIDER_ID AS EPIC_PROVIDER_ID,
    RAW_CLARITY_FF_CARTS.FTE_TOTAL AS FTE_TOTAL,
    RAW_CLARITY_FF_CARTS.HEALTH_SYS_ADMINISTRATION AS HEALTH_SYS_ADMINISTRATION,
    RAW_CLARITY_FF_CARTS.INPATIENT_CFTE_TIME AS INPATIENT_CFTE_TIME,
    RAW_CLARITY_FF_CARTS.LEAVE_RETURN_DATE AS LEAVE_RETURN_DATE,
    RAW_CLARITY_FF_CARTS.LEAVE_START_DATE AS LEAVE_START_DATE,
    RAW_CLARITY_FF_CARTS.MAPPED_CPSC_SUBSPECIALTY AS MAPPED_CPSC_SUBSPECIALTY,
    RAW_CLARITY_FF_CARTS.NON_CLINICAL AS NON_CLINICAL,
    RAW_CLARITY_FF_CARTS.OR_PROCEDURE_FTE_TIME AS OR_PROCEDURE_FTE_TIME,
    RAW_CLARITY_FF_CARTS.OTHER_CFTE AS OTHER_CFTE,
    RAW_CLARITY_FF_CARTS.OUTPATIENT_CFTE_TIME AS OUTPATIENT_CFTE_TIME,
    RAW_CLARITY_FF_CARTS.RATIONAL_FOR_ADJUSTMENT AS RATIONAL_FOR_ADJUSTMENT,
    RAW_CLARITY_FF_CARTS.RESEARCH AS RESEARCH,
    RAW_CLARITY_FF_CARTS.START_DATE AS START_DATE,
    RAW_CLARITY_FF_CARTS.STRATEGIC_TOTAL AS STRATEGIC_TOTAL,
    RAW_CLARITY_FF_CARTS.TEACHING AS TEACHING,
    RAW_CLARITY_FF_CARTS.TERM_DATE AS TERM_DATE,
    RAW_CLARITY_FF_CARTS.YEAR_MONTH AS YEAR_MONTH,
    RAW_CLARITY_FF_CARTS.PROVIDER_TYPE AS PROVIDER_TYPE,
    RAW_CLARITY_FF_CARTS.DEPARTMENT_NAME AS DEPARTMENT_NAME,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_bkp", "FF_CARTS") }} RAW_CLARITY_FF_CARTS
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_CLARITY_FF_CARTS.EPIC_PROVIDER_ID) = lower(C.EPIC_PROVIDER_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        