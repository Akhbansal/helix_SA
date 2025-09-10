
--Model to load incremental data from DIM_OR_WOUND_CLASS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_OR_WOUND_CLASS',
    unique_key='NATIVE_OR_WOUND_CLASS_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_ZC_OR_WOUND_CLASS'),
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
    TO_CHAR(STG_ZC_OR_WOUND_CLASS.WND_CLS_C) AS NATIVE_OR_WOUND_CLASS_ID,
    STG_ZC_OR_WOUND_CLASS.TITLE AS OR_WOUND_CLASS_DESC,
    COALESCE(
            (SELECT MAX(OR_WOUND_CLASS_ID) 
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_OR_WOUND_CLASS')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY NATIVE_OR_WOUND_CLASS_ID) AS OR_WOUND_CLASS_ID,
 
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_zc_or_wound_class") }} STG_ZC_OR_WOUND_CLASS

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_ZC_OR_WOUND_CLASS.WND_CLS_C) = lower(C.NATIVE_OR_WOUND_CLASS_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        