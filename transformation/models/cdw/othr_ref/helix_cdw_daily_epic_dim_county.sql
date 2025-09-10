
--Model to load incremental data from DIM_COUNTY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_COUNTY',
    unique_key='NATIVE_EPIC_COUNTY_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_COUNTY'),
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
    COALESCE(
                (SELECT MAX(COUNTY_ID_SK)
                FROM {{ source('helix_analytics_de_proj_cdw','DIM_COUNTY')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY ZC_COUNTY.INTERNAL_ID) AS COUNTY_ID_SK,
    ZC_COUNTY.NAME AS COUNTY_DESC,
    'Epic-'||ZC_COUNTY.INTERNAL_ID AS NATIVE_COUNTY_ID,
    ZC_COUNTY.INTERNAL_ID AS NATIVE_EPIC_COUNTY_ID,
    'EPIC' as DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_zc_county") }} ZC_COUNTY
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(ZC_COUNTY.INTERNAL_ID) = lower(C.NATIVE_EPIC_COUNTY_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        