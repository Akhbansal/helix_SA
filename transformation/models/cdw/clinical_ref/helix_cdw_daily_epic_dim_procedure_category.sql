--Model to load incremental data from DIM_PROCEDURE_CATEGORY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_PROCEDURE_CATEGORY',
    unique_key=['NATIVE_PROCEDURE_CATEGORY_ID','DATA_SOURCE_NAME'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_EDP_PROC_CAT_INFO'),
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
                (SELECT MAX(PROCEDURE_CATEGORY_ID_SK)
                FROM {{ source('helix_analytics_de_proj_cdw','DIM_PROCEDURE_CATEGORY')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY STG_EDP_PROC_CAT_INFO.PROC_CAT_ID) AS PROCEDURE_CATEGORY_ID_SK,
    STG_EDP_PROC_CAT_INFO.PROC_CAT_ID AS NATIVE_PROCEDURE_CATEGORY_ID,
    STG_EDP_PROC_CAT_INFO.PROC_CAT_NAME AS PROCEDURE_CATEGORY_DESCRIPTION,
    STG_EDP_PROC_CAT_INFO.DEF_ORDER_CLASS_C AS NON_MED_ORDER_CLASS_ID,
    STG_EDP_PROC_CAT_INFO.ORDER_TYPE_C AS NON_MED_ORDER_TYPE_ID,
    NULL AS NON_MED_ORDER_SUB_TYPE_ID,
    NULL AS NATIVE_NON_MED_ORDER_SUB_TYPE_ID,
    'EPIC' as DATA_SOURCE_NAME,
    STG_EDP_PROC_CAT_INFO.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
   
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_edp_proc_cat_info") }} STG_EDP_PROC_CAT_INFO
   

{% if is_incremental() %}
    WHERE STG_EDP_PROC_CAT_INFO.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_PROCEDURE_CATEGORY.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}