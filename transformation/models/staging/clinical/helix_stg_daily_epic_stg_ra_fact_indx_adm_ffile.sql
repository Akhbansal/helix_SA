--Model to load incremental data from STG_RA_FACT_INDX_ADM_FFile

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_RA_FACT_INDX_ADM_FFile',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw','VW_RA_STG2_F1_READM_G1_5_NEW'),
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

with cte as(
    SELECT 
    F1_GRP_ID, INDX_ADM_GRP_ID, INDX_ADM_GRP_NAME, MRN, INPATIENT_ID, F1_INPATIENT_ID, PARENT_GRP_FLG, PATIENT_ID, NATIVE_ACCT_NUM_ID, ADM_DATE, ADM_DATE_KEY, DISCH_DATE, 
    DISCH_DATE_KEY, PRMRY_ICD_DX_ID, AGE, ICD_VER_NUM, CMS_YN, INSURANCE_ID, PLANNED_ADM_YN, PREV_INPATIENT_ID, PREV_NATIVE_ACCT_NUM_ID, DAYS_FROM_PREV_DISCH_DATE, INDX_ADM_CNT,
    DELETED_YN, ---??
    C_SX_YN, D_DX_YN, F1_SX_YN, F2_DX_YN, ER_VISIT_ID, DEPT_ID, ADM_NS_ID, DISCH_NS_ID, DISPOSITION_ID, DRG_ID, FACILITY_ID, ADM_ATTEND_ID, DISCH_ATTEND_ID, SERVICE_GRP_ID,
    SERVICE_ID, AGE_GRP_ID, READM_MEASURE_TYPE_ID, INDX_ADM_REC_EXISTS, ICD_DX_DESC, CARRY_INDX, PREV_INDX, SEQ, INDX_DISCH_DT,
    READM_FLG, DAYS_TO_READM , 1 as READM_IND, 1 as READM_WIN_ID
    FROM {{ source('helix_analytics_de_proj_cdw','VW_RA_STG2_F1_READM_G1_5_NEW') }}   
    where inpatient_id not in (select distinct s.INPATIENT_ID from {{ ref('helix_stg_daily_epic_stg_ra_adm_icd10') }} s where s.planned_adm_yn = 2 and s.inpatient_id is not null)

    UNION ALL 

    SELECT 
    F1_GRP_ID, INDX_ADM_GRP_ID, INDX_ADM_GRP_NAME,MRN, INPATIENT_ID, F1_INPATIENT_ID, PARENT_GRP_FLG, PATIENT_ID, NATIVE_ACCT_NUM_ID, ADM_DATE, ADM_DATE_KEY, DISCH_DATE, 
    DISCH_DATE_KEY, PRMRY_ICD_DX_ID, AGE, ICD_VER_NUM, CMS_YN, INSURANCE_ID, PLANNED_ADM_YN, PREV_INPATIENT_ID, PREV_NATIVE_ACCT_NUM_ID, DAYS_FROM_PREV_DISCH_DATE, INDX_ADM_CNT, 
    DELETED_YN, --??
    C_SX_YN, D_DX_YN, F1_SX_YN, F2_DX_YN, ER_VISIT_ID, DEPT_ID, ADM_NS_ID, DISCH_NS_ID, DISPOSITION_ID, DRG_ID, FACILITY_ID, ADM_ATTEND_ID, DISCH_ATTEND_ID,  SERVICE_GRP_ID,
    SERVICE_ID, AGE_GRP_ID, READM_MEASURE_TYPE_ID, INDX_ADM_REC_EXISTS, ICD_DX_DESC, CARRY_INDX, PREV_INDX, SEQ, INDX_DISCH_DT, READM_FLG, 
    DAYS_TO_READM , 1 as READM_IND, 1 as READM_WIN_ID
   FROM  {{ source('helix_analytics_de_proj_cdw','VW_RA_STG2_F1_READM_G6_10_NEW') }}
    where inpatient_id not in (select distinct s.INPATIENT_ID from {{ ref('helix_stg_daily_epic_stg_ra_adm_icd10') }} s where s.planned_adm_yn = 2 and s.inpatient_id is not null)
)

select
    cte.CARRY_INDX as INDX_ADM_ID,
    cte.READM_IND AS READM_IND,
    CTE.DAYS_TO_READM AS DAYS_TO_READM,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM CTE

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	    