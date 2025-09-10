
--Model to load incremental data from STG_CLARITY_TPL_CYCLES

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_TPL_CYCLES',
    unique_key='TREATMENT_PLAN_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_TPL_CYCLES'),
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
    RAW_TPL_CYCLES.TREATMENT_PLAN_ID AS TREATMENT_PLAN_ID,
    RAW_TPL_CYCLES.LINE AS LINE,
    RAW_TPL_CYCLES.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_TPL_CYCLES.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_TPL_CYCLES.CYCLE_ID AS CYCLE_ID,
    RAW_TPL_CYCLES.CYCLE_NAME AS CYCLE_NAME,
    RAW_TPL_CYCLES.CYCLE_STATUS_C AS CYCLE_STATUS_C,
    RAW_TPL_CYCLES.CYCLE_START_DATE AS CYCLE_START_DATE,
    RAW_TPL_CYCLES.CYCLE_WAIT_AFTER AS CYCLE_WAIT_AFTER,
    RAW_TPL_CYCLES.CYCLE_MAX_LEAD AS CYCLE_MAX_LEAD,
    RAW_TPL_CYCLES.CYCLE_MAX_LAG AS CYCLE_MAX_LAG,
    RAW_TPL_CYCLES.ANCHOR_DAY AS ANCHOR_DAY,
    RAW_TPL_CYCLES.CYCLE_CREATED_BY_ID AS CYCLE_CREATED_BY_ID,
    RAW_TPL_CYCLES.CYCLE_CREATED_ON_TM AS CYCLE_CREATED_ON_TM,
    RAW_TPL_CYCLES.CYCLE_COMMENT AS CYCLE_COMMENT,
    RAW_TPL_CYCLES.CYCLE_NUM AS CYCLE_NUM,
    RAW_TPL_CYCLES.CYC_STAT_CHG_USR_ID AS CYC_STAT_CHG_USR_ID,
    RAW_TPL_CYCLES.CYC_STAT_CHG_DTTM AS CYC_STAT_CHG_DTTM,
    RAW_TPL_CYCLES.CYC_STAT_CHG_COMM AS CYC_STAT_CHG_COMM,
    RAW_TPL_CYCLES.CYC_SOURCE_UID AS CYC_SOURCE_UID,
    RAW_TPL_CYCLES.PRL_CYCLE_SRC_ID AS PRL_CYCLE_SRC_ID,
    RAW_TPL_CYCLES.CONVERSION_CYC_SRC AS CONVERSION_CYC_SRC,
    RAW_TPL_CYCLES.CONVERSION_CYC_TRGT AS CONVERSION_CYC_TRGT,
    RAW_TPL_CYCLES.CYCLE_PATTERN_SOURCE_LINE AS CYCLE_PATTERN_SOURCE_LINE,
    RAW_TPL_CYCLES.CYCLE_CREATION_METHOD_C AS CYCLE_CREATION_METHOD_C,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_TPL_CYCLES.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_TPL_CYCLES") }} RAW_TPL_CYCLES

{% if is_incremental() %}
    WHERE RAW_TPL_CYCLES.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_TPL_CYCLES.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        