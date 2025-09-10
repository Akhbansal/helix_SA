
--Model to load incremental data from STG_CLARITY_FACILITY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_FACILITY',
    unique_key='LOC_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_LOC'),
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
    RAW_CLARITY_LOC.RECORD_STATUS AS RECORD_STATUS,
    RAW_ZC_DEL_STATUS.DEL_STATUS_C AS DEL_STATUS_C,
    RAW_ZC_DEL_STATUS.NAME AS NAME,
    RAW_ZC_DEL_STATUS.TITLE AS TITLE,
    RAW_ZC_DEL_STATUS.ABBR AS ABBR,
    RAW_ZC_DEL_STATUS.INTERNAL_ID AS INTERNAL_ID,
    RAW_CLARITY_LOC.LOC_ID AS LOC_ID,
    RAW_CLARITY_LOC.LOC_NAME AS LOC_NAME,
    RAW_CLARITY_LOC.LOCATION_ABBR AS LOCATION_ABBR,
    RAW_CLARITY_LOC.GL_PREFIX AS GL_PREFIX,
    TO_CHAR(TO_NUMBER(SERV_AREA_ID)) AS SERV_AREA_ID,
    RAW_CLARITY_LOC.POS_CODE AS POS_CODE,
    RAW_CLARITY_LOC.ADT_LOCATION_TYPE_C AS ADT_LOCATION_TYPE_C,
    RAW_CLARITY_LOC.ADT_PARENT_ID AS ADT_PARENT_ID,
    TO_CHAR(TO_NUMBER(POS_TYPE_C)) AS POS_TYPE_C,
    RAW_CLARITY_LOC.HOSP_PARENT_LOC_ID AS HOSP_PARENT_LOC_ID,
    null as SOURCE_SYSTEM,
    COALESCE(
            (SELECT MAX(STG_CLARITY_FACILITY.STG_FACILITY_ID_SK)
            FROM {{ source('helix_analytics_de_proj_stg','STG_CLARITY_FACILITY')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY loc_id) AS STG_FACILITY_ID_SK,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_LOC.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_LOC") }} RAW_CLARITY_LOC
    LEFT JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_ZC_DEL_STATUS') }} RAW_ZC_DEL_STATUS 
	ON RAW_ZC_DEL_STATUS.DEL_STATUS_C=RAW_CLARITY_LOC.RECORD_STATUS
	

{% if is_incremental() %}
    WHERE RAW_CLARITY_LOC.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_FACILITY.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        