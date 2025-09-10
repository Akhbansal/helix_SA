

--Model to load incremental data from RAW_ZC_COUNTY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized=var('type_of_load'),
    alias='STG_CLARITY_ZC_COUNTY',
    unique_key='NAME',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
    source('helix_analytics_de_proj_raw', 'RAW_ZC_COUNTY'),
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
    ZC_COUNTY.COUNTY_C AS COUNTY_C,
    ZC_COUNTY.NAME AS NAME,
    ZC_COUNTY.TITLE AS TITLE,
    ZC_COUNTY.ABBR AS ABBR,
    ZC_COUNTY.INTERNAL_ID AS INTERNAL_ID,
    'EPIC' as DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_ZC_COUNTY") }}  ZC_COUNTY

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(ZC_COUNTY.NAME) = lower(C.NAME))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        