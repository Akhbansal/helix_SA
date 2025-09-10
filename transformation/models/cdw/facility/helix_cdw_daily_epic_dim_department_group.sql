
--Model to load incremental data from DIM_DEPARTMENT_GROUP

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_DEPARTMENT_GROUP',
    unique_key=['NATIVE_DEPARTMENT_ID','GROUPER_CODE','GROUPER_TYPE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_DEPARTMENT_GROUP'),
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
            (SELECT MAX(DEPARTMENT_GROUPER_ID_SK)
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT_GROUP')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY STG_CLARITY_DEPARTMENT_GROUP.DEPARTMENT_ID) AS DEPARTMENT_GROUPER_ID_SK,
    DIM_DEPARTMENT.DEPARTMENT_ID_SK AS DEPARTMENT_ID,
    CAST(STG_CLARITY_DEPARTMENT_GROUP.DEPARTMENT_ID AS VARCHAR) AS NATIVE_DEPARTMENT_ID,
    STG_CLARITY_DEPARTMENT_GROUP.GROUPER_CODE AS GROUPER_CODE,
    STG_CLARITY_DEPARTMENT_GROUP.GROUPER_TYPE AS GROUPER_TYPE,
    STG_CLARITY_DEPARTMENT_GROUP.GROUPER_NAME AS GROUPER_NAME,
    STG_CLARITY_DEPARTMENT_GROUP.GROUP_ID AS GROUP_ID,
    STG_CLARITY_DEPARTMENT_GROUP.GROUP_DESCRIPTION AS GROUP_DESCRIPTION,
    NULL AS GROUP_DESCRIPTION_2,
    NULL AS GROUP_DESCRIPTION_3,
    NULL AS GROUP_DESCRIPTION_4,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_DEPARTMENT_GROUP.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_department_group") }} STG_CLARITY_DEPARTMENT_GROUP
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT') }} 
    on cast(STG_CLARITY_DEPARTMENT_GROUP.DEPARTMENT_ID as varchar) =DIM_DEPARTMENT.NATIVE_DEPARTMENT_ID and DIM_DEPARTMENT.DATA_SOURCE_NAME='EPIC'
    

{% if is_incremental() %}
    WHERE STG_CLARITY_DEPARTMENT_GROUP.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_DEPARTMENT_GROUP.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        