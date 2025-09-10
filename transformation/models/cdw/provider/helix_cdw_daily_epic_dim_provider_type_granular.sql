
--Model to load incremental data from DIM_PROVIDER_TYPE_GRANULAR

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_PROVIDER_TYPE_GRANULAR',
    unique_key='PROVIDER_TYPE_GRANULAR_ID_SK',
    pre_hook=["{{ get_materialization() }}",
    "{{ set_query_tagging() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_PROV_TYPE'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}"],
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
    STG_CLARITY_ZC_PROV_TYPE.PROVIDER_TYPE_GRANULAR_ID_SK AS PROVIDER_TYPE_GRANULAR_ID_SK,
    STG_CLARITY_ZC_PROV_TYPE.PROV_TYPE_C AS NATIVE_PROVIDER_TYPE_GRANULAR_ID,
    STG_CLARITY_ZC_PROV_TYPE.NAME AS PROVIDER_TYPE_GRANULAR_NAME,
    STG_CLARITY_ZC_PROV_TYPE.TITLE AS PROVIDER_TYPE_GRANULAR_TITLE,
    STG_CLARITY_ZC_PROV_TYPE.ABBR AS PROVIDER_TYPE_GRANULAR_ABBREVIATION,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_zc_prov_type") }} STG_CLARITY_ZC_PROV_TYPE
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_CLARITY_ZC_PROV_TYPE.PROVIDER_TYPE_GRANULAR_ID_SK) = lower(C.PROVIDER_TYPE_GRANULAR_ID_SK))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        