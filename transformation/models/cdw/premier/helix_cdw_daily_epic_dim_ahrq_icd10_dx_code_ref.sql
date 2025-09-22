
--Model to load incremental data from DIM_AHRQ_ICD10_DX_CODE_REF


--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_ICD10_DX_CODE_REF',
       unique_key=["ICD_CODE"],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
      source('helix_analytics_de_proj_stg', 'STG_PREM_ICD10_DGNSIS_CODE_RFRNCE'),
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
COALESCE(
           (SELECT MAX(ICD10_DX_CODE_REF_ID) 
           FROM {{ source('helix_analytics_de_proj_cdw','DIM_AHRQ_ICD10_DX_CODE_REF')}}), 0
       ) + ROW_NUMBER() OVER (ORDER BY ICD_CODE) AS ICD10_DX_CODE_REF_ID,
STG_DCR.ICD_CODE as ICD_CODE ,
STG_DCR.ICD_DES AS ICD_DESCRIPTION,
STG_DCR.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
STG_DCR.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref('helix_stg_daily_premier_stg_prem_icd10_dgnsis_code_rfrnce') }} STG_DCR
    
{% if is_incremental() %}
    WHERE STG_DCR.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

         