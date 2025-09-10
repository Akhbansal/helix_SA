
-- Model to load incremental data from fact_fpg_carts_allocation

-- if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='fact_fpg_carts_allocation',
    unique_key='FPG_PROVIDER_ALLOCATION_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_FPG_CARTS_ALLOCATION'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","{ set_query_tagging() }"],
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

WITH CTE as
(
SELECT STG_FPG_CARTS_ALLOCATION.STG_FPG_CARTS_ALLOCATION_KEY,
 STG_FPG_CARTS_ALLOCATION.YEAR_MONTH,
 STG_FPG_CARTS_ALLOCATION.EZID,
 STG_FPG_CARTS_ALLOCATION.EPIC_PROVIDER_ID,
 STG_FPG_CARTS_ALLOCATION.PROVIDER_KEY,
 STG_FPG_CARTS_ALLOCATION.INPATIENT_CFTE_TIME,
 STG_FPG_CARTS_ALLOCATION.OUTPATIENT_CFTE_TIME,
 STG_FPG_CARTS_ALLOCATION.OR_PROCEDURE_FTE_TIME,
 STG_FPG_CARTS_ALLOCATION.OTHER_CFTE,
 STG_FPG_CARTS_ALLOCATION.CFTE_TOTAL,
 STG_FPG_CARTS_ALLOCATION.CLINICAL_ADMINISTRATION,
 STG_FPG_CARTS_ALLOCATION.HEALTH_SYS_ADMINISTRATION,
 STG_FPG_CARTS_ALLOCATION.RESEARCH,
 STG_FPG_CARTS_ALLOCATION.TEACHING,
 STG_FPG_CARTS_ALLOCATION.STRATEGIC_CLINICAL,
 STG_FPG_CARTS_ALLOCATION.STRATEGIC_NON_CLINICAL,
 STG_FPG_CARTS_ALLOCATION.NON_CFTE_TOTAL,
 STG_FPG_CARTS_ALLOCATION.FTE_TOTAL,
STG_FPG_CARTS_ALLOCATION.DEPARTMENT_GROUP_ID,
FACT_FPG_PROVIDER_ALLOCATION.FPG_PROVIDER_ALLOCATION_ID_SK
FROM {{ source('helix_analytics_de_proj_stg','STG_FPG_CARTS_ALLOCATION')}} STG_FPG_CARTS_ALLOCATION
LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'FACT_FPG_CARTS_ALLOCATION') }} FACT_FPG_PROVIDER_ALLOCATION ON FPG_CARTS_ALLOCATION.FPG_CARTS_ALLOCATION_KEY = FACT_FPG_PROVIDER_ALLOCATION.FPG_PROVIDER_ALLOCATION_ID_SK

 where YEAR_MONTH >= '202305' AND YEAR_MONTH <= '202505'
)
,

STG_CLARITY_AVAILABILITY as
(
SELECT CLARITY_AVAILABILITY.SLOT_LENGTH as SLOT_LENGTH, CLARITY_AVAILABILITY.SLOT_BEGIN_TIME as SLOT_BEGIN_TIME, CLARITY_AVAILABILITY.PROV_ID as PROV_ID 
FROM (
    
        select sum(slot_length) SLOT_LENGTH ,to_char(slot_begin_time,'YYYYMM') SLOT_BEGIN_TIME , PROV_ID
        FROM  {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT')}} dept 
        INNER JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT_REPORT_GROUP')}} rptgrp ON dept.NativeDeptRptGroupMMGId  = rptgrp.nativedepartmentrptgroupid
        INNER JOIN {{ source('helix_analytics_de_proj_stg','STG_AVAILABILITY')}} stg ON dept.nativedeptid = stg.department_id
        where stg.Time_unavail_yn ='N'
        and departmentrptgroupname ='FPG'
        group by to_char(slot_begin_time,'YYYYMM'), prov_id
    ) CLARITY_AVAILABILITY

)

SELECT 
    CTE.FPG_PROVIDER_ALLOCATION_KEY AS FPG_PROVIDER_ALLOCATION_ID,
    CTE.ALLOCATION_YEAR_MONTH_KEY AS ALLOCATION_YEAR_MONTH,
    CTE.CFTE AS CLINICAL FULL TIME EQUIVALENT ,
    CTE.NCFTE AS N_C_FTE,
    CTE.FTE AS FULL_TIME_EMPLOYEE_COUNT,
    CTE.EZID AS EMPLOYEE_NUMBER,
    CTE.INPATIENT_CFTE_TIME AS INPATIENT_CFTE_TIME,
    CTE.OUTPATIENT_CFTE_TIME AS OUTPATIENT_CFTE_TIME,
    CTE.OR_PROCEDURE_FTE_TIME AS OR_PROCEDURE_FTE_TIME,
    CTE.OTHER_CFTE AS OTHER_CFTE,
    CTE.CLINICAL_ADMINISTRATION AS CLINICAL_ADMINISTRATION,
    CTE.HEALTH_SYS_ADMINISTRATION AS HEALTH_SYS_ADMINISTRATION,
    CTE.RESEARCH AS RESEARCH,
    CTE.TEACHING AS TEACHING,
    CTE.STRATEGIC_CLINICAL AS STRATEGIC_CLINICAL,
    CTE.STRATEGIC_NON_CLINICAL AS STRATEGIC_NON_CLINICAL,
    CTE.BUDGETED_TIME AS BUDGETED_TIME,
    CLARITY_AVAILABILITY.SLOT_ALLOCATION AS SLOT_ALLOCATION,
    'EPIC' AS DATA_SOURCE_NAME
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM CTE CTE
LEFT JOIN STG_CLARITY_AVAILABILITY ON CLARITY_AVAILABILITY.SLOT_BEGIN_TIME = CTE.YEAR_MONTH AND CLARITY_AVAILABILITY.PROV_ID = CTE.EPIC_PROVIDER_ID    

{% if is_incremental() %}
    WHERE None > (select COALESCE(max(fact_fpg_carts_allocation.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
 