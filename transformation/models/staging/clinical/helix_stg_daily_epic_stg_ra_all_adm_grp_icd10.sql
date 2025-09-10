--Model to load incremental data from STG_RA_ALL_ADM_GRP_ICD10

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_RA_ALL_ADM_GRP_ICD10',
    unique_key = '',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw','VW_RA_ALL_ADM_GRP'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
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

    VW_RA_ALL_ADM_GRP.INDX_ADM_GRP_ID AS INDX_ADM_GRP_ID,
    VW_RA_ALL_ADM_GRP.INDX_ADM_GRP_NAME AS INDX_ADM_GRP_NAME,
    VW_RA_ALL_ADM_GRP.MRN AS MRN,
    VW_RA_ALL_ADM_GRP.INPATIENT_ID AS INPATIENT_ID,
    VW_RA_ALL_ADM_GRP.PATIENT_ID AS PATIENT_ID,
    VW_RA_ALL_ADM_GRP.NATIVE_ACCT_NUM_ID AS NATIVE_ACCT_NUM_ID,
    VW_RA_ALL_ADM_GRP.ADM_DATE AS ADM_DATE,
    VW_RA_ALL_ADM_GRP.ADM_DATE_KEY AS ADM_DATE_KEY,
    VW_RA_ALL_ADM_GRP.DISCH_DATE AS DISCH_DATE,
    VW_RA_ALL_ADM_GRP.DISCH_DATE_KEY AS DISCH_DATE_KEY,
    VW_RA_ALL_ADM_GRP.PRMRY_ICD_DX_ID AS PRMRY_ICD_DX_ID,
    VW_RA_ALL_ADM_GRP.AGE AS AGE,
    VW_RA_ALL_ADM_GRP.ICD_DX_VER_NUM AS ICD_DX_VER_NUM,
    VW_RA_ALL_ADM_GRP.CMS_YN AS CMS_YN,
    VW_RA_ALL_ADM_GRP.INSURANCE_ID AS INSURANCE_ID,
    VW_RA_ALL_ADM_GRP.PLANNED_ADM_YN AS PLANNED_ADM_YN,
    VW_RA_ALL_ADM_GRP.PREV_INPATIENT_ID AS PREV_INPATIENT_ID,
    VW_RA_ALL_ADM_GRP.PREV_NATIVE_ACCT_NUM_ID AS PREV_NATIVE_ACCT_NUM_ID,
    VW_RA_ALL_ADM_GRP.PREV_DISCH_DATE AS PREV_DISCH_DATE,
    VW_RA_ALL_ADM_GRP.DAYS_FROM_PREV_DISCH_DATE AS DAYS_FROM_PREV_DISCH_DATE,
    1 AS INDX_ADM_CNT,
    VW_RA_ALL_ADM_GRP.DELETED_YN AS DELETED_YN,
    VW_RA_ALL_ADM_GRP.C_SX_YN AS C_SX_YN,
    VW_RA_ALL_ADM_GRP.D_DX_YN AS D_DX_YN,
    VW_RA_ALL_ADM_GRP.F1_SX_YN AS F1_SX_YN,
    VW_RA_ALL_ADM_GRP.F2_DX_YN F2_DX_YN,
    VW_RA_ALL_ADM_GRP.ER_VISIT_ID AS ER_VISIT_ID,
    NULL AS DEPT_ID,
    VW_RA_ALL_ADM_GRP.ADM_NS_ID AS ADM_NS_ID,
    VW_RA_ALL_ADM_GRP.DISCH_NS_ID AS DISCH_NS_ID,
    VW_RA_ALL_ADM_GRP.DISPOSITION_ID AS DISPOSITION_ID,
    VW_RA_ALL_ADM_GRP.DRG_ID AS DRG_ID,
    VW_RA_ALL_ADM_GRP.FACILITY_ID AS FACILITY_ID,
    VW_RA_ALL_ADM_GRP.ADM_ATTEND_ID AS ADM_ATTEND_ID,
    VW_RA_ALL_ADM_GRP.DISCH_ATTEND_ID AS DISCH_ATTEND_ID,
    NULL AS SERVICE_GRP_ID,
    VW_RA_ALL_ADM_GRP.SERVICE_ID AS SERVICE_ID,
    NULL AS AGE_GRP_ID,
    VW_RA_ALL_ADM_GRP.READM_MEASURE_TYPE_ID AS READM_MEASURE_TYPE_ID,
    NULL AS INDX_ADM_REC_EXISTS,
    VW_RA_ALL_ADM_GRP.ICD_DX_DESC AS ICD_DX_DESC,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

FROM
    
    {{ source('helix_analytics_de_proj_cdw','VW_RA_ALL_ADM_GRP') }} VW_RA_ALL_ADM_GRP

{% if is_incremental() %}  
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}