--Model to load incremental data from DIM_AHRQ_PROCEDURAL_TERMINOLOGY_REFERENCE	


--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_PROCEDURAL_TERMINOLOGY_REFERENCE',
    unique_key='CPT_CODE',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_CURRENT_PROCEDURAL_TERMINOLOGY'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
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
                (SELECT MAX(CUR_PROCEDUREL_TERMINOLOGY_ID_SK)
                FROM {{ source('helix_analytics_de_proj_cdw','DIM_AHRQ_PROCEDURAL_TERMINOLOGY_REFERENCE')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY STG_PCPT.CPT_CODE) AS  CUR_PROCEDUREL_TERMINOLOGY_ID_SK,
STG_PCPT.CPT_CODE,
STG_PCPT.CPT_DESC AS CPT_DESCRIPTION,
STG_PCPT.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
'PREMIER' AS DATA_SOURCE_NAME,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref('helix_stg_daily_premier_stg_prem_current_procedral_trmnlgy') }} STG_PCPT
    
{% if is_incremental() %}
    WHERE STG_PCPT.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        