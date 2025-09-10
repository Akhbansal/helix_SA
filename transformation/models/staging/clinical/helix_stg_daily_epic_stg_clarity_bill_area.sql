
--Model to load incremental data from STG_CLARITY_BILL_AREA

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_BILL_AREA',
    unique_key="BILL_AREA_ID",
    pre_hook=["{{ get_materialization() }}",
    "{{ set_query_tagging() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_BILL_AREA'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","TRUNCATE TABLE {{this}}"],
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
            (SELECT MAX(BILL_AREA_ID_SK) 
            FROM {{ source('helix_analytics_de_proj_stg','STG_CLARITY_BILL_AREA')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY RAW_CLARITY_BILL_AREA.BILL_AREA_ID) AS BILL_AREA_ID_SK,
    RAW_CLARITY_BILL_AREA.BILL_AREA_ID AS BILL_AREA_ID,
    RAW_CLARITY_BILL_AREA.RECORD_NAME AS RECORD_NAME,
    --RAW_CLARITY_BILL_AREA.BILL_AREA_CODE AS BILL_AREA_CODE,
    RAW_CLARITY_BILL_AREA.ABBR AS ABBR,
    RAW_CLARITY_BILL_AREA.FIN_DIV_ID AS FIN_DIV_ID,
    RAW_CLARITY_BILL_AREA.FIN_SUBDIV_ID AS FIN_SUBDIV_ID,
    RAW_CLARITY_BILL_AREA.RECORD_STATUS_C AS RECORD_STATUS_C,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_BILL_AREA") }} RAW_CLARITY_BILL_AREA
    

{% if is_incremental() %}
    --WHERE RAW_CLARITY_BILL_AREA.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_BILL_AREA.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        