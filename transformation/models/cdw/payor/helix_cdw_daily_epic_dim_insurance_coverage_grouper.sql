
--Model to load incremental data from DIM_INSURANCE_COVERAGE_GROUPER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_INSURANCE_COVERAGE_GROUPER',
    unique_key=['INSURANCE_COVERAGE_ID', 'GROUPER_CODE', 'GROUPER_TYPE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_COVERAGE_GROUPER'),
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
    STG_CLARITY_COVERAGE_GROUPER.GROUP_DESCRIPTION AS GROUP_DESCRIPTION,
    COALESCE(
            (SELECT MAX(INSURANCE_COVERAGE_GROUPER_ID) 
            FROM {{ this }}), 0
        ) + ROW_NUMBER() OVER (ORDER BY STG_CLARITY_COVERAGE_GROUPER.GROUPER_CODE) AS INSURANCE_COVERAGE_GROUPER_ID,
    DIM_INSURANCE_COVERAGE.NATIVE_COVERAGE_ID AS INSURANCE_COVERAGE_ID,
    CAST(STG_CLARITY_COVERAGE_GROUPER.GROUPER_CODE as varchar) AS GROUPER_CODE,
    STG_CLARITY_COVERAGE_GROUPER.GROUPER_TYPE AS GROUPER_TYPE,
    STG_CLARITY_COVERAGE_GROUPER.GROUPER_NAME AS GROUPER_NAME,
    STG_CLARITY_COVERAGE_GROUPER.GROUP_ID AS GROUP_ID_SK,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_COVERAGE_GROUPER.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_coverage_grouper") }} STG_CLARITY_COVERAGE_GROUPER
    LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_INSURANCE_COVERAGE") }}  DIM_INSURANCE_COVERAGE 
	ON DIM_INSURANCE_COVERAGE.NATIVE_COVERAGE_ID=STG_CLARITY_COVERAGE_GROUPER.COVERAGE_ID
	

{% if is_incremental() %}
    WHERE STG_CLARITY_COVERAGE_GROUPER.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_INSURANCE_COVERAGE_GROUPER.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        