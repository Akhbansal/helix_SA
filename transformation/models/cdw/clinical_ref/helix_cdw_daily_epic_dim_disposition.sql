
--Model to load incremental data from DIM_DISPOSITION

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_DISPOSITION',
    unique_key='NATIVE_DISPOSITION_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_DISCH_DISP'),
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
            (SELECT MAX(DISPOSITION_ID_SK)
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_DISPOSITION')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY DISCH_DISP_C) AS DISPOSITION_ID_SK,
    STG_CLARITY_ZC_DISCH_DISP.NAME AS DISPOSITION_DESCRIPTION,
    COALESCE(DISCH_DISP_C, 'BLANK') AS NATIVE_DISPOSITION_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_zc_disch_disp") }} STG_CLARITY_ZC_DISCH_DISP
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_CLARITY_ZC_DISCH_DISP.DISCH_DISP_C) = lower(C.NATIVE_DISPOSITION_ID))
   AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        