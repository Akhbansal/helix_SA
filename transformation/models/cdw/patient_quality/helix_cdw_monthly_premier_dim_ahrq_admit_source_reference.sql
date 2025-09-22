-- delete before load
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_ADMIT_SOURCE_REFERENCE',
    unique_key=['ADMIT_SOURCE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_STNDRD_ADMSN_SRC_REF'),
        this,
        var('batch_name'),
        model.original_file_path,
       ''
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
    SRC_REF.ADMIT_SOURCE as ADMIT_SOURCE,
    SRC_REF.ADMIT_SOURCE_DESCRIPTION as ADMIT_SOURCE_DESCRIPTION,
          COALESCE(
       (SELECT MAX(STANDARD_ADMISSION_SOURCE_REFERENCE_ID) FROM {{ this }}), 0) 
       + ROW_NUMBER() OVER (ORDER BY ADMIT_SOURCE) AS STANDARD_ADMISSION_SOURCE_REFERENCE_ID, 
--(SELECT CASE WHEN MAX(STANDARD_ADMISSION_SOURCE_REFERENCE_ID) IS NULL THEN 1 ELSE MAX(STANDARD_ADMISSION_SOURCE_REFERENCE_ID)+1 END AS STANDARD_ADMISSION_SOURCE_REFERENCE_ID FROM {{this}}) AS STANDARD_ADMISSION_SOURCE_REFERENCE_ID,
    -- AGE_REF.CHECKSUM_HASH_KEY AS CHECKSUM_HASH_KEY,
    SRC_REF.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
    SRC_REF.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref("helix_stg_monthly_premier_stg_prem_stndrd_admsn_src_ref") }} SRC_REF 

{% if is_incremental() %}

   WHERE LAST_MODIFIED_DATE > (select COALESCE(max(DIM_AHRQ_ADMIT_SOURCE_REFERENCE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}
