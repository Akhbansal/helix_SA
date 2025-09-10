
--Model to load incremental data from STG_CLARITY_DEPARTMENT_GROUP

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_DEPARTMENT_GROUP',
    unique_key=['DEPARTMENT_ID','GROUPER_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_DEPARTMENT_GROUPER'),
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
    STG_CLARITY_DEPARTMENT_GROUPER.DEPARTMENT_ID AS DEPARTMENT_ID,
    STG_CLARITY_DEPARTMENT_GROUPER.GROUPER_CODE AS GROUPER_CODE,
    STG_CLARITY_DEPARTMENT_GROUPER.GROUPER_TYPE AS GROUPER_TYPE,
    STG_CLARITY_GROUPER.GROUPER_NAME AS GROUPER_NAME,
    STG_CLARITY_DEPARTMENT_GROUPER.GROUP_ID AS GROUP_ID,
    STG_CLARITY_DEPARTMENT_GROUPER.GROUP_DESCRIPTION AS GROUP_DESCRIPTION,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_DEPARTMENT_GROUPER.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_department_grouper") }} STG_CLARITY_DEPARTMENT_GROUPER
LEFT JOIN
    {{ ref('helix_stg_daily_epic_stg_clarity_fin_department_dim') }}  STG_CLARITY_FIN_DEPARTMENT_DIM
    ON STG_CLARITY_FIN_DEPARTMENT_DIM.NATIVE_DEPARTMENT_ID = to_char(STG_CLARITY_DEPARTMENT_GROUPER.DEPARTMENT_ID) 
    AND STG_CLARITY_FIN_DEPARTMENT_DIM.IS_DEPRTMENT_YN='1' 
    AND STG_CLARITY_DEPARTMENT_GROUPER.GROUPER_TYPE='DEP'
LEFT JOIN
    {{ ref('helix_stg_daily_epic_stg_clarity_grouper') }} STG_CLARITY_GROUPER 
	ON STG_CLARITY_GROUPER.GROUPER_CODE=STG_CLARITY_DEPARTMENT_GROUPER.GROUPER_CODE
	

{% if is_incremental() %}
    WHERE STG_CLARITY_DEPARTMENT_GROUPER.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_DEPARTMENT_GROUP.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        