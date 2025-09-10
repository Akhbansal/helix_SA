
--Model to load incremental data from DIM_BEAKER_LAB_TEMPLATE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_BEAKER_LAB_TEMPLATE',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_BEAKER_LAB_TEMPLATE'),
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
STG_BEAKER_LAB_TEMPLATE.COMPONENT_ID        AS COMPONENT_ID,
STG_BEAKER_LAB_TEMPLATE.COMMON_NAME         AS COMMON_NAME,
STG_BEAKER_LAB_TEMPLATE.MPI_ID              AS MPI_ID,
STG_BEAKER_LAB_TEMPLATE.SOFT_COMPONENT_ID   AS SOFT_COMPONENT_ID,
CURRENT_DATE() AS LOAD_DATE,                      
Null             AS LOOKUP_LAB_TEST_ID,
STG_BEAKER_LAB_TEMPLATE.ALTERNATE_SOFT_COMPONENT_ID    AS ALTERNATE_SOFT_COMPONENT_ID,
Null   AS ALTERNATE_LOOKUP_LAB_TEST_ID,
STG_BEAKER_LAB_TEMPLATE.LOINC_CODE                     AS LOINC_CODE,
Null     AS MAP_TO_LOOKUP_LAB_TEST_ID,
Null           AS MAP_TO_COMPONENT_ID,
STG_BEAKER_LAB_TEMPLATE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source('helix_analytics_de_proj_stg', 'STG_BEAKER_LAB_TEMPLATE') }} STG_BEAKER_LAB_TEMPLATE

{% if is_incremental() %}
    WHERE STG_BEAKER_LAB_TEMPLATE.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
         AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        