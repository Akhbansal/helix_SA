-- TRunc & Reload
--Model to load incremental data from 

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PREM_CLINICAL_FOCUS_GRP_RFRNCE',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_CLINICAL_FOCUS_GROUP_REFERENCE'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}",
    "TRUNCATE TABLE {{this}}",
    "{{ set_query_tagging() }}"],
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
    GRP_REF.CFG_SUBCLASS_CODE AS CFG_SUBCLASS_CODE,
    GRP_REF.CFG_SUBCLASS_DESC AS CFG_SUBCLASS_DESC,
    GRP_REF.CFG_CODE AS CFG_CODE,
    GRP_REF.CFG_DESC AS CFG_DESC,

   -- {{ dbt_utils.generate_surrogate_key(['PROVIDER_PHY_NAME','PRAC_SPECIALTY_CODE','PRAC_SPECIALTY_DESC']) }} AS CHECKSUM_HASH_KEY,

    GRP_REF.SOURCE_LAST_MODIFIED_UTC AS LAST_MODIFIED_DATE,
    'PREMIER' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }} 
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_CLINICAL_FOCUS_GROUP_REFERENCE") }} GRP_REF

{% if is_incremental() %}
    -- WHERE AHRQ_PATIENT_SAFETY_INDICATOR90.LAST_MODIFIED_DATE > (select COALESCE(max(AHRQ_PATIENT_SAFETY_INDICATORS90.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }} 
{% endif %}
