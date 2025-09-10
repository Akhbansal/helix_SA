-- delete before load
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_REFERENCE',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_AHRQ_REF'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}", "truncate table  IF EXISTS {{this}} ", "{{ set_query_tagging() }}"
        ],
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
CAST(AHRQ_REF.VBP_TYPE AS VARCHAR) AS VBP_TYPE,
CAST(AHRQ_REF.VBP_YEAR AS VARCHAR) AS VBP_YEAR,
CAST(AHRQ_REF.MEASURE_CODE AS VARCHAR) AS MEASURE_CODE,
AHRQ_REF.PSI_IQI_VERSION_ID AS PSI_IQI_VERSION_ID,
CAST(AHRQ_REF.NQF_WEIGHT AS VARCHAR) AS NQF_WEIGHT,
CAST(AHRQ_REF.K_FACTOR AS VARCHAR) AS K_FACTOR,
AHRQ_REF.VBP_START_DATE AS VBP_START_DATE,
AHRQ_REF.VBP_END_DATE AS VBP_END_DATE,
CAST(AHRQ_REF.CMS_VBP_ACHIEVEMENT_THRESHOLD AS VARCHAR) AS CMS_VBP_ACHIEVEMENT_THRESHOLD,
CAST(AHRQ_REF.CMS_VBP_BENCHMARK AS VARCHAR) AS CMS_VBP_BENCHMARK,
COALESCE(
    (SELECT MAX(AHRQ_REFERENCE_ID) 
    FROM {{ this }}), 0
) + ROW_NUMBER() OVER (ORDER BY VBP_YEAR) AS AHRQ_REFERENCE_ID,
AHRQ_REF.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref('helix_stg_monthly_premier_stg_prem_ahrq_ref') }} AHRQ_REF

{% if is_incremental() %}

    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}