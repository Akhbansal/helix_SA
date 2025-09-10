
--Model to load incremental data from DIM_ANESTHESIA

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_ANESTHESIA',
    unique_key='ANESTHESIA_DESCRIPTION',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_ANESTHESIA'),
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
    LTRIM(RTRIM(STG_ANESTHESIA.NAME)) AS ANESTHESIA_DESCRIPTION,
    COALESCE(
            (SELECT MAX(ANESTHESIA_ID) 
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_ANESTHESIA')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY ANESTHESIA_DESCRIPTION) AS ANESTHESIA_ID,
 
    NULL AS NATIVE_EPIC_OR_ANESTHESIA_ID,
    '-1' AS NATIVE_ANESTHESIA_ID,
    LTRIM(RTRIM(STG_ANESTHESIA.ANESTHESIA_TYPE_C)) AS NATIVE_EPIC_ANESTHESIA_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_anesthesia") }} STG_ANESTHESIA

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_ANESTHESIA.NAME) = lower(C.ANESTHESIA_DESCRIPTION))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        