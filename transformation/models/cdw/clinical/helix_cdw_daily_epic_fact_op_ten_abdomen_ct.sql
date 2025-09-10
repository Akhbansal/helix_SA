
--Model to load incremental data from FACT_OP_TEN_ABDOMEN_CT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_OP_TEN_ABDOMEN_CT',
    unique_key='OP_TEN_ABDOMEN_CT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_HB_ACCTHAR'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","{{set_query_tagging()}}"],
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
    COALESCE(
            (SELECT MAX(OP_TEN_ABDOMEN_CT_ID) 
            FROM {{this}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY MRN) AS OP_TEN_ABDOMEN_CT_ID,
    STG_CLARITY_HB_ACCTHAR.INCLUDED_IN_MEASURE AS INCLUDED_IN_MEASURE,
    STG_CLARITY_HB_ACCTHAR.REASON_FOR_EXCLUSION_ICD_CODE AS REASON_FOR_EXCLUSION_ICD_CODE,
    STG_CLARITY_HB_ACCTHAR.BASE_CLASS AS BASE_CLASS,
    STG_CLARITY_HB_ACCTHAR.ACCOUNT_CLASS AS ACCOUNT_CLASS,
    STG_CLARITY_HB_ACCTHAR.MRN AS MRN,
    TO_NUMBER(HAR_ACCOUNT_ID) AS HAR_ACCOUNT_ID,
    STG_CLARITY_HB_ACCTHAR.DATE_OF_BIRTH AS DOB,
    STG_CLARITY_HB_ACCTHAR.ABDOMEN_CT_CPT_CODE AS ABDOMEN_CT_CPT_CODE,
    STG_CLARITY_HB_ACCTHAR.CPT_CODE_DESC AS CPT_CODE_DESCRIPTION,
    STG_CLARITY_HB_ACCTHAR.PROCEDURE_DATE AS PROCEDURE_DATE,
    STG_CLARITY_HB_ACCTHAR.NUMERATOR_IMAGING_CPT_CODE AS NUMERATOR_IMAGING_CPT_CODE,
    STG_CLARITY_HB_ACCTHAR.SERVICE_AREA AS SERVICE_AREA,
    STG_CLARITY_HB_ACCTHAR.LOC_NAME AS LOCATION_NAME,
    STG_CLARITY_HB_ACCTHAR.DEPARTMENT_NAME AS DEPARTMENT_NAME,
    STG_CLARITY_HB_ACCTHAR.AUTHORIZINGPHYSICIAN AS AUTHORIZING_PHYSICIAN,
    STG_CLARITY_HB_ACCTHAR.ALL_ICD_CODES AS ALL_ICD_CODES,
    STG_CLARITY_HB_ACCTHAR.ALL_ICD_CODES_NAMES AS ALL_ICD_CODES_NAMES,
    CASE WHEN 
    LTRIM(RTRIM(UPPER(STG_CLARITY_HB_ACCTHAR.INCLUDED_IN_MEASURE)))='YES'
    AND STG_CLARITY_HB_ACCTHAR.NUMERATOR_IMAGING_CPT_CODE <>'N/A' THEN 1 ELSE 0 END AS NEW_RECORD_FLAG,

    CASE WHEN DATE_PART('YEAR', PROCEDURE_DATE) = DATE_PART('YEAR', CURRENT_TIMESTAMP) THEN 1 ELSE 0 END AS  CURRENT_YEAR_FLAG,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_HB_ACCTHAR.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_hb_accthar") }} STG_CLARITY_HB_ACCTHAR
    
{% if is_incremental() %}
    WHERE STG_CLARITY_HB_ACCTHAR.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_OP_TEN_ABDOMEN_CT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}} FACT_OP_TEN_ABDOMEN_CT)
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}