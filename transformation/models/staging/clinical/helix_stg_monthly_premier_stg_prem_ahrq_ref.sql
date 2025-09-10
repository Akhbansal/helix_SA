-- TRunc & Reload
--Model to load incremental data from 

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PREM_AHRQ_REF',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_AHRQ_REFERENCE'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","truncate table  IF EXISTS {{this}} ","{{ set_query_tagging() }}"],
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

AHRQ_REF.VBP_TYPE AS VBP_TYPE,
AHRQ_REF.VBP_YEAR AS VBP_YEAR,
AHRQ_REF.MEASURE_CODE AS MEASURE_CODE,
AHRQ_REF.PSI_IQI_VERSION AS PSI_IQI_VERSION_ID,
AHRQ_REF.NQF_WEIGHT AS NQF_WEIGHT,
AHRQ_REF.K_FACTOR AS K_FACTOR,
AHRQ_REF.VBP_START_DATE AS VBP_START_DATE,
AHRQ_REF.VBP_END_DATE AS VBP_END_DATE,
AHRQ_REF.CMS_VBP_ACHIEVEMENT_THRESHOLD AS CMS_VBP_ACHIEVEMENT_THRESHOLD,
AHRQ_REF.CMS_VBP_BENCHMARK AS CMS_VBP_BENCHMARK,

   -- {{ dbt_utils.generate_surrogate_key(['PROVIDER_PHY_NAME','PRAC_SPECIALTY_CODE','PRAC_SPECIALTY_DESC']) }} AS CHECKSUM_HASH_KEY,

    'PREMIER' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_AHRQ_REFERENCE") }} AHRQ_REF

{% if is_incremental() %}
    -- WHERE AHRQ_PATIENT_SAFETY_INDICATOR90.LAST_MODIFIED_DATE > (select COALESCE(max(AHRQ_PATIENT_SAFETY_INDICATORS90.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
