
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_PRACTITIONER_REFERENCE',
    unique_key=['PROVIDER_NUMBER','PROVIDER_PHY_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_PRACTITIONER_REF'),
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
 
-- Build a source CTE that produces the generated CHECKSUM_HASH_KEY so we can reuse it in the incremental filter
with source_cte as (
    select
        PRAC_REF.PROVIDER_NUMBER  as PROVIDER_NUMBER,
        PRAC_REF.PROVIDER_PHY_CODE as PROVIDER_PHY_CODE,
        PRAC_REF.PROVIDER_PHY_NAME as PROVIDER_PHY_NAME,
        PRAC_REF.PRAC_SPECIALTY_CODE as PRAC_SPECIALTY_CODE,
        PRAC_REF.PRAC_SPECIALTY_DESC as PRAC_SPECIALTY_DESCRIPTION,
        -- generated checksum/hashing key (canonical column name)
        {{ dbt_utils.generate_surrogate_key(['PROVIDER_PHY_NAME','PRAC_SPECIALTY_CODE']) }} as CHECKSUM_HASH_KEY,
        PRAC_REF.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
        PRAC_REF.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
    from {{ ref('helix_stg_monthly_premier_stg_prem_practitioner_ref') }} PRAC_REF
),
 
max_sk as (
    select coalesce(max(PRACTITIONER_REF_ID_SK), 0) as max_sk from {{ this }}
)
 
select
    s.PROVIDER_NUMBER,
    s.PROVIDER_PHY_CODE,
    s.PROVIDER_PHY_NAME,
    s.PRAC_SPECIALTY_CODE,
    s.PRAC_SPECIALTY_DESCRIPTION,
 
    -- start surrogate from max existing (0 when empty) + row_number
    (select max_sk from max_sk)
      + ROW_NUMBER() OVER (ORDER BY s.PROVIDER_NUMBER, s.PROVIDER_PHY_CODE) AS PRACTITIONER_REF_ID_SK,
 
    -- expose generated checksum with canonical name for incremental logic
    s.CHECKSUM_HASH_KEY,
 
    s.DATA_SOURCE_NAME,
    s.LAST_MODIFIED_DATE,
 
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
from source_cte s
 
{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
      AND NOT EXISTS (
          select 1
          from {{ this }} c
          where c.CHECKSUM_HASH_KEY = s.CHECKSUM_HASH_KEY
      )
{% endif %}
 