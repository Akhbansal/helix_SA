
--Model to load incremental data from DIM_BILL_AREA

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental', 
    alias='DIM_BILL_AREA',
    unique_key="NATIVE_BILL_AREA_ID",
    pre_hook=["{{ get_materialization() }}",
    "{{ set_query_tagging() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_BILL_AREA'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}"],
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
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_BILL_AREA')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY STG_CLARITY_BILL_AREA.BILL_AREA_ID) AS BILL_AREA_ID_SK,
    TO_CHAR(STG_CLARITY_BILL_AREA.FIN_DIV_ID) AS FINANCIAL_DIVISION_ID,
    TO_CHAR(STG_CLARITY_BILL_AREA.BILL_AREA_ID) AS NATIVE_BILL_AREA_ID,
    TO_CHAR(STG_CLARITY_BILL_AREA.RECORD_NAME) AS BILL_AREA_DESCRIPTION,
    TO_CHAR(STG_CLARITY_BILL_AREA.ABBR) AS BILL_AREA_CODE,
    NULL AS BILL_AREA_STATUS_ID,
    TO_CHAR(STG_CLARITY_BILL_AREA.ABBR) AS BILL_AREA_ABBREVIATION,
    TO_CHAR(STG_CLARITY_BILL_AREA.FIN_SUBDIV_ID) AS FINANCIAL_SUBDIVISION_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_bill_area") }} STG_CLARITY_BILL_AREA
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_CLARITY_BILL_AREA.BILL_AREA_ID) = lower(C.NATIVE_BILL_AREA_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        