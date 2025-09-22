
--Model to load incremental data from DIM_CALL_CENTER_IDLE_CODE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_CALL_CENTER_IDLE_CODE',
    unique_key=['REASON_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CISCO_CALL_CENTER_IDLE_CODE'),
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


WITH CTEMAIN AS (     
SELECT 
    COALESCE(
            (SELECT MAX(CALL_CENTER_IDLE_ID_SK) 
            FROM {{ this }}), 0
        ) + ROW_NUMBER() OVER (ORDER BY STG_CISCO_CALL_CENTER_IDLE_CODE.REASON_CODE,STG_CISCO_CALL_CENTER_IDLE_CODE.DESCRIPTION) AS CALL_CENTER_IDLE_ID_SK,
    STG_CISCO_CALL_CENTER_IDLE_CODE.DESCRIPTION AS DESCRIPTION,
    STG_CISCO_CALL_CENTER_IDLE_CODE.PRODUNPROD AS CATEGORY,
    STG_CISCO_CALL_CENTER_IDLE_CODE.SUBCATEGORY AS SUB_CATEGORY,
    STG_CISCO_CALL_CENTER_IDLE_CODE.REASON_CODE AS REASON_CODE,
    'CISCO' AS DATA_SOURCE_NAME,
    STG_CISCO_CALL_CENTER_IDLE_CODE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    dense_rank () OVER (PARTITION BY STG_CISCO_CALL_CENTER_IDLE_CODE.REASON_CODE ORDER BY STG_CISCO_CALL_CENTER_IDLE_CODE.DESCRIPTION DESC) AS IDLE_rank,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_cisco_call_center_idle_code") }} STG_CISCO_CALL_CENTER_IDLE_CODE
    )

,CTERNK AS (
    SELECT 
CTEMAIN.CALL_CENTER_IDLE_ID_SK,
    CTEMAIN.DESCRIPTION,
    CTEMAIN.CATEGORY,
    CTEMAIN.SUB_CATEGORY,
    CTEMAIN.REASON_CODE,
    CTEMAIN.DATA_SOURCE_NAME,
    CTEMAIN.LAST_MODIFIED_DATE,
    CTEMAIN.BATCH_ID,
	CTEMAIN.JOB_ID,
	CTEMAIN.EXECUTION_ID,
	CTEMAIN.INSTANCE_ID,
    CTEMAIN.CREATED_BY,
    CTEMAIN.CREATED_TIMESTAMP,  
    CTEMAIN.MODIFIED_BY,
    CTEMAIN.MODIFIED_TIMESTAMP
    from CTEMAIN
where CTEMAIN.IDLE_rank = 1
)

SELECT * FROM CTERNK

{% if is_incremental() %}
    WHERE CTERNK.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_CALL_CENTER_IDLE_CODE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        