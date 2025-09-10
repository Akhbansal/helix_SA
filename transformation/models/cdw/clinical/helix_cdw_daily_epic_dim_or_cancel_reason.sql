
--Model to load incremental data from DIM_OR_CANCEL_REASON

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_OR_CANCEL_REASON',
    unique_key='NATIVE_OR_CANCEL_REASON_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_ZC_OR_CANCEL_REASON'),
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
   NULL AS ACTIVE,
   'E'||TO_CHAR(STG_ZC_OR_CANCEL_REASON.CANCEL_REASON_C) AS NATIVE_OR_CANCEL_REASON_ID,
   STG_ZC_OR_CANCEL_REASON.ABBR AS OR_CANCEL_REASON_ABBREVIATION,
   STG_ZC_OR_CANCEL_REASON.NAME AS OR_CANCEL_REASON_DESCRIPTION,
    COALESCE(
            (SELECT MAX(OR_CANCEL_REASON_ID_SK) 
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_OR_CANCEL_REASON')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY NATIVE_OR_CANCEL_REASON_ID) AS OR_CANCEL_REASON_ID_SK,
 
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_zc_or_cancel_reason") }} STG_ZC_OR_CANCEL_REASON

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE ('E'||TO_CHAR(STG_ZC_OR_CANCEL_REASON.CANCEL_REASON_C))= (C.NATIVE_OR_CANCEL_REASON_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        