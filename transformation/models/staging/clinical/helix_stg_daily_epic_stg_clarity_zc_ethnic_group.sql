--Model to load incremental data from STG_ZC_ETHNIC_GROUP

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_ZC_ETHNIC_GROUP',
    unique_key='NATIVE_GRANULAR_ETHNICITY_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_ZC_ETHNIC_GROUP'),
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

SELECT Distinct
    RAW_ZC_ETHNIC_GROUP.ETHNIC_GROUP_C AS ETHNIC_GROUP_C,
    RAW_ZC_ETHNIC_GROUP.NAME AS NAME,
    RAW_ZC_ETHNIC_GROUP.TITLE AS TITLE,
    RAW_ZC_ETHNIC_GROUP.ABBR AS ABBR,
    RAW_ZC_ETHNIC_GROUP.INTERNAL_ID AS INTERNAL_ID,
    RAW_ZC_ETHNIC_GROUP.INTERNAL_ID AS NATIVE_GRANULAR_ETHNICITY_ID,
    RAW_ZC_REGADDL_PAT_3.NAME AS GRANULAR_ETHNICITY_DESCRIPTION,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_ZC_ETHNIC_GROUP") }} RAW_ZC_ETHNIC_GROUP
    LEFT JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_ZC_REGADDL_PAT_3') }} RAW_ZC_REGADDL_PAT_3 
	ON RAW_ZC_REGADDL_PAT_3.internal_id = RAW_ZC_ETHNIC_GROUP.internal_id
	

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_ZC_ETHNIC_GROUP.INTERNAL_ID) = lower(C.NATIVE_GRANULAR_ETHNICITY_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}



        