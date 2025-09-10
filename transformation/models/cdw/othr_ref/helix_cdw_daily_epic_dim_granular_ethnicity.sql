
--Model to load incremental data from DIM_GRANULAR_ETHNICITY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_GRANULAR_ETHNICITY',
    unique_key='NATIVE_GRANULAR_ETHNICITY_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_ETHNIC_GROUP'),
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
            (SELECT MAX(ETHNICITY_ID_SK)
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_GRANULAR_ETHNICITY')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY NATIVE_GRANULAR_ETHNICITY_ID) AS ETHNICITY_ID_SK,
    STG_CLARITY_ZC_ETHNIC_GROUP.NATIVE_GRANULAR_ETHNICITY_ID AS NATIVE_GRANULAR_ETHNICITY_ID,
    STG_CLARITY_ZC_ETHNIC_GROUP.ETHNIC_GROUP_C AS NATIVE_ETHNICITY_ID,
    STG_CLARITY_ZC_ETHNIC_GROUP.GRANULAR_ETHNICITY_DESCRIPTION AS GRANULAR_ETHNICITY_DESCRIPTION,
    STG_CLARITY_ZC_ETHNIC_GROUP.ABBR AS ETHNICITY_ABBREVIATION,
    STG_CLARITY_ZC_ETHNIC_GROUP.NAME AS ETHNICITY_DESCRIPTION,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_zc_ethnic_group") }} STG_CLARITY_ZC_ETHNIC_GROUP
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_CLARITY_ZC_ETHNIC_GROUP.NATIVE_GRANULAR_ETHNICITY_ID) = lower(C.NATIVE_GRANULAR_ETHNICITY_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }} 
{% endif %}

        