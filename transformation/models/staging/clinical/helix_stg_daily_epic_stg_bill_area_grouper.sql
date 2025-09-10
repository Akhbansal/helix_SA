
--Model to load incremental data from STG_BILL_AREA_GROUPER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_BILL_AREA_GROUPER',
    unique_key=['AREA_GROUPER_ID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_BILL_AREA_GROUPER'),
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
    RAW_BILL_AREA_GROUPER.AREA_GROUPER_ID AS AREA_GROUPER_ID,
	RAW_BILL_AREA_GROUPER.BILL_AREA_ID AS BILL_AREA_ID,
	RAW_BILL_AREA_GROUPER.NATIVE_BILL_AREA_ID AS NATIVE_BILL_AREA_ID,
	RAW_BILL_AREA_GROUPER.GROUPER_CODE AS GROUPER_CODE,
	RAW_BILL_AREA_GROUPER.GROUPER_TYPE AS GROUPER_TYPE,
	RAW_BILL_AREA_GROUPER.GROUPER_NAME AS GROUPER_NAME,
	RAW_BILL_AREA_GROUPER.GROUP_ID AS GROUP_ID,
	RAW_BILL_AREA_GROUPER.GROUP_DESCRIPTION AS GROUP_DESCRIPTION,
	RAW_BILL_AREA_GROUPER.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_BILL_AREA_GROUPER") }} RAW_BILL_AREA_GROUPER
    

{% if is_incremental() %}
    WHERE RAW_BILL_AREA_GROUPER.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
         AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
