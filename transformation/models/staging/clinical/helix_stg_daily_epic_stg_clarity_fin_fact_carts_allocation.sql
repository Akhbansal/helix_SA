
--Model to load incremental data from STG_CLARITY_FIN_FACT_CARTS_ALLOCATION

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_FIN_FACT_CARTS_ALLOCATION',
    unique_key="NATIVE_EPIC_PROVIDER_ID",
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_FF_CARTS'),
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
    STG_CLARITY_FF_CARTS.ADMIN_TOTAL AS ADMIN_TOTAL,
    STG_CLARITY_FF_CARTS.CFTE_TOTAL AS CFTE_TOTAL,
    STG_CLARITY_FF_CARTS.CLINICAL_ADMINISTRATION AS CLINICAL_ADMINISTRATION,
    STG_CLARITY_FF_CARTS.CLINICAL_MEAC AS CLINICAL_MEAC,
    STG_CLARITY_FF_CARTS.CLINICAL_MMG_NONPRECEPTING AS CLINICAL_MMG_NONPRECEPTING,
    STG_CLARITY_FF_CARTS.CLINICAL_MMG_PRECEPTING AS CLINICAL_MMG_PRECEPTING,
    STG_CLARITY_FF_CARTS.CLINICAL_OTHER AS CLINICAL_OTHER,
    STG_CLARITY_FF_CARTS.EPIC_PROVIDER_ID AS NATIVE_EPIC_PROVIDER_ID,
    STG_CLARITY_FF_CARTS.FTE_TOTAL AS FTE_TOTAL,
    STG_CLARITY_FF_CARTS.HEALTH_SYS_ADMINISTRATION AS HEALTH_SYS_ADMINISTRATION,
    STG_CLARITY_FF_CARTS.INPATIENT_CFTE_TIME AS INPATIENT_CFTE_TIME,
    STG_CLARITY_FF_CARTS.LEAVE_RETURN_DATE AS LEAVE_RETURN_DATE,
    STG_CLARITY_FF_CARTS.LEAVE_START_DATE AS LEAVE_START_DATE,
    STG_CLARITY_FF_CARTS.MAPPED_CPSC_SUBSPECIALTY AS SUBSPECIALTY_NAME,
    STG_CLARITY_FF_CARTS.NON_CLINICAL AS NON_CLINICAL,
    STG_CLARITY_FF_CARTS.OR_PROCEDURE_FTE_TIME AS OR_PROCEDURE_FTE_TIME,
    STG_CLARITY_FF_CARTS.OTHER_CFTE AS OTHER_CFTE,
    STG_CLARITY_FF_CARTS.OUTPATIENT_CFTE_TIME AS OUTPATIENT_CFTE_TIME,
    STG_CLARITY_FF_CARTS.RATIONAL_FOR_ADJUSTMENT AS RATIONAL_FOR_ADJUSTMENT,
    STG_CLARITY_FF_CARTS.RESEARCH AS RESEARCH,
    STG_CLARITY_FF_CARTS.START_DATE AS START_DATE,
    STG_CLARITY_FF_CARTS.STRATEGIC_TOTAL AS STRATEGIC_TOTAL,
    STG_CLARITY_FF_CARTS.TEACHING AS TEACHING,
    STG_CLARITY_FF_CARTS.TERM_DATE AS TERM_DATE,
    STG_CLARITY_FF_CARTS.YEAR_MONTH AS YEAR_MONTH,
    STG_CLARITY_FF_CARTS.YEAR_MONTH AS DATE_KEY,
    STG_CLARITY_FF_CARTS.PROVIDER_TYPE  as PROVIDER_TYPE,
    STG_CLARITY_FF_CARTS.DEPARTMENT_NAME  as NATIVE_EPIC_DEPARTMENT_GROUPER31,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_ff_carts") }} STG_CLARITY_FF_CARTS
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_CLARITY_FF_CARTS.EPIC_PROVIDER_ID) = lower(C.NATIVE_EPIC_PROVIDER_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        