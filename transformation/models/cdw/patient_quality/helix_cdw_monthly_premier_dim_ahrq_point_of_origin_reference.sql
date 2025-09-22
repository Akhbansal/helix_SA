-- delete before load
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_POINT_OF_ORIGIN_REFERENCE',
    unique_key=['POINT_OF_ORIGIN'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_POINT_OF_ORIGIN_REF'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}", "{{ set_query_tagging() }}"
        ],
    post_hook=[
    "{{ update_last_updated_timestamp(this,model.original_file_path) }}",
    "{{update_post_data_load_task_run_stats(
        this,
        var('batch_name'),
        model.original_file_path,
        'COMPLETED',
        'NA',
       ''
    )}}"
    ]
)}}

SELECT
    POINT_REF.POINT_OF_ORIGIN AS POINT_OF_ORIGIN,
    POINT_REF.POINT_OF_ORIGIN_DESC AS POINT_OF_ORIGIN_DESCRIPTION,
          COALESCE(
       (SELECT MAX(POINT_OF_ORIGIN_REFERENCE_ID_SK) FROM {{ this }}), 0) 
       + ROW_NUMBER() OVER (ORDER BY POINT_OF_ORIGIN) AS POINT_OF_ORIGIN_REFERENCE_ID_SK,
  ---  (SELECT CASE WHEN MAX(POINT_OF_ORIGIN_REFERENCE_ID_SK) IS NULL THEN 1 ELSE MAX(POINT_OF_ORIGIN_REFERENCE_ID_SK)+1 END AS POINT_OF_ORIGIN_REFERENCE_ID_SK FROM {{this}}) AS POINT_OF_ORIGIN_REFERENCE_ID_SK,
    -- AGE_REF.CHECKSUM_HASH_KEY AS CHECKSUM_HASH_KEY,
    POINT_REF.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
    POINT_REF.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
  {{ ref("helix_stg_monthly_premier_stg_prem_point_of_origin_ref")}} POINT_REF

{% if is_incremental() %}

   WHERE LAST_MODIFIED_DATE > (select COALESCE(max(DIM_AHRQ_POINT_OF_ORIGIN_REFERENCE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}