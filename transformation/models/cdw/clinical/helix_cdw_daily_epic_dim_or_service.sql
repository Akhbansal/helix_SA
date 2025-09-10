
--Model to load incremental data from DIM_OR_SERVICE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_OR_SERVICE',
    unique_key='NORMALIZED_OR_SERVICE_DESCRIPTION',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_ZC_OR_SERVICE'),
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
    STG_ZC_OR_SERVICE.SERVICE_C AS NORMALIZED_OR_SERVICE_DESCRIPTION,
    COALESCE(
            (SELECT MAX(OR_SERVICE_ID) 
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_OR_SERVICE')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY NORMALIZED_OR_SERVICE_DESCRIPTION) AS OR_SERVICE_ID,
    
    'EPIC-'||NORMALIZED_OR_SERVICE_DESCRIPTION AS NATIVE_OR_SERVICE_ID,
    STG_ZC_OR_SERVICE.NAME AS OR_SERVICE_LONG_DESCRIPTION,
    CASE
        WHEN NORMALIZED_OR_SERVICE_DESCRIPTION IS NOT NULL
            AND POSITION('EPIC-' IN NORMALIZED_OR_SERVICE_DESCRIPTION) = 0
        THEN STG_ZC_OR_SERVICE.SERVICE_C
        ELSE OR_SERVICE_LONG_DESCRIPTION
    END AS OR_SERVICE_DESCRIPTION,

    
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_zc_or_service") }} STG_ZC_OR_SERVICE


{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_ZC_OR_SERVICE.SERVICE_C) = lower(C.NORMALIZED_OR_SERVICE_DESCRIPTION))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        