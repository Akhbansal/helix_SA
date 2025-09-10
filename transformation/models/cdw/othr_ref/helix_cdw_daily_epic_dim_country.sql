
--Model to load incremental data from DIM_COUNTRY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
   materialized='incremental',
   alias='DIM_COUNTRY',
   unique_key='NATIVE_EPIC_COUNTRY_ID',
   pre_hook=["{{ get_materialization() }}",
   "{{update_pre_data_load_task_run_stats(
       source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_COUNTRY'),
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
   ZC_COUNTRY.TITLE AS COUNTRY_DESC,
   'Epic-'||ZC_COUNTRY.INTERNAL_ID AS NATIVE_COUNTRY_ID,
   COALESCE(
            (SELECT MAX(DIM_COUNTRY.COUNTRY_ID_SK)
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_COUNTRY')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY NATIVE_COUNTRY_ID) AS COUNTRY_ID_SK,
   ZC_COUNTRY.INTERNAL_ID AS NATIVE_EPIC_COUNTRY_ID,
   ZC_COUNTRY.NAME AS COUNTRY_NAME,
   'EPIC' AS DATA_SOURCE_NAME,
   {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref("helix_stg_daily_epic_stg_clarity_zc_country") }} ZC_COUNTRY


{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(ZC_COUNTRY.INTERNAL_ID) = lower(C.NATIVE_EPIC_COUNTRY_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

