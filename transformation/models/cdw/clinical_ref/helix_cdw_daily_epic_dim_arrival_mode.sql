
--Model to load incremental data from DIM_ARRIVAL_MODE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_ARRIVAL_MODE',
    unique_key='NATIVE_ARRIVAL_MODE_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_ARRIV_MEANS'),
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
    STG_CLARITY_ZC_ARRIV_MEANS.INTERNAL_ID AS INTERNAL_ID,
    COALESCE(NAME, 'BLANK') AS ARRIVAL_MODE_DESCRIPTION,
    --(SELECT CASE WHEN MAX(ARRIVAL_MODE_ID_SK) IS NULL THEN 1 ELSE MAX(ARRIVAL_MODE_ID_SK)+1 
    --END AS ARRIVAL_MODE_ID_SK FROM {{this}}) AS ARRIVAL_MODE_ID_SK,
    COALESCE(
            (SELECT MAX(ARRIVAL_MODE_ID) 
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_ARRIVAL_MODE')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY MEANS_OF_ARRV_C) AS ARRIVAL_MODE_ID,
    COALESCE(MEANS_OF_ARRV_C, 'BLANK') AS NATIVE_ARRIVAL_MODE_ID,
    COALESCE(MEANS_OF_ARRV_C, 'BLANK') AS NATIVE_EPIC_ARRIVAL_MODE_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_zc_arriv_means") }} STG_CLARITY_ZC_ARRIV_MEANS
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_CLARITY_ZC_ARRIV_MEANS.MEANS_OF_ARRV_C) = lower(C.NATIVE_ARRIVAL_MODE_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        