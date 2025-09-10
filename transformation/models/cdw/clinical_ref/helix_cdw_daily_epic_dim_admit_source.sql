
--Model to load incremental data from DIM_ADMIT_SOURCE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_ADMIT_SOURCE',
    unique_key='NATIVE_ADMIT_SOURCE_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_ADM_SOURCE'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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
  COALESCE(LTRIM(RTRIM(STG_ZC_ADM_SOURCE.ADMIT_SOURCE_C)),'BLANK') AS NATIVE_ADMIT_SOURCE_ID,
COALESCE(NAME, 'BLANK') AS ADMIT_SOURCE_DESCRIPTION,
   COALESCE(
            (SELECT MAX(DIM_ADMIT_SOURCE.ADMIT_SOURCE_ID)
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_ADMIT_SOURCE')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY ADMIT_SOURCE_C) AS ADMIT_SOURCE_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_zc_adm_source") }} STG_ZC_ADM_SOURCE

 
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_ZC_ADM_SOURCE.ADMIT_SOURCE_C) = lower(C.NATIVE_ADMIT_SOURCE_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        