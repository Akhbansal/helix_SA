
--Model to load incremental data from STG_CLARITY_GROUPER_ITEMS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_GROUPER_ITEMS',
    unique_key='GROUPER_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_GROUPER_ITEMS'),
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
    RAW_GROUPER_ITEMS.GROUPER_ID AS GROUPER_ID,
    RAW_GROUPER_ITEMS.GROUPER_NAME AS GROUPER_NAME,
    RAW_GROUPER_ITEMS.DESCRIPTION AS DESCRIPTION,
    RAW_GROUPER_ITEMS.CONTEXT_INI AS CONTEXT_INI,
    RAW_GROUPER_ITEMS.CONCEPT_LOGIC AS CONCEPT_LOGIC,
    RAW_GROUPER_ITEMS.CM_LOG_ONWER_ID AS CM_LOG_ONWER_ID,
    RAW_GROUPER_ITEMS.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_GROUPER_ITEMS.GROUPER_TYPE_C AS GROUPER_TYPE_C,
    RAW_GROUPER_ITEMS.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_GROUPER_ITEMS.RLTD_TMPLT_RELS_YN AS RLTD_TMPLT_RELS_YN,
    RAW_GROUPER_ITEMS.RECORD_STATUS_C AS RECORD_STATUS_C,
    RAW_GROUPER_ITEMS.RESTR_TO_SNOMED_YN AS RESTR_TO_SNOMED_YN,
    RAW_GROUPER_ITEMS.EXCL_SPEC_TERM_YN AS EXCL_SPEC_TERM_YN,
    RAW_GROUPER_ITEMS.INC_MED_ROUTE_YN AS INC_MED_ROUTE_YN,
    RAW_GROUPER_ITEMS.SLICERDICER_EXCL_YN AS SLICERDICER_EXCL_YN,
    RAW_GROUPER_ITEMS.PROV_DISPLAY_NAME AS PROV_DISPLAY_NAME,
    RAW_GROUPER_ITEMS.CUI_LOGIC_TYPE_C AS CUI_LOGIC_TYPE_C,
    RAW_GROUPER_ITEMS.BASE_GROUPER_ID AS BASE_GROUPER_ID,
    RAW_GROUPER_ITEMS.COMPILED_CONTEXT AS COMPILED_CONTEXT,
    RAW_GROUPER_ITEMS.EXTERNAL_ID_TYPE_C AS EXTERNAL_ID_TYPE_C,
    RAW_GROUPER_ITEMS.EXTERNAL_GROUPER_ID AS EXTERNAL_GROUPER_ID,
    RAW_GROUPER_ITEMS.COMPILE_ALL_CONTEXTS_YN AS COMPILE_ALL_CONTEXTS_YN,
    RAW_GROUPER_ITEMS.RECORD_TYPE_C AS RECORD_TYPE_C,
    RAW_GROUPER_ITEMS.LAST_COMPILED_UTC_DTTM AS LAST_COMPILED_UTC_DTTM,
    RAW_GROUPER_ITEMS.FAM_HX_MAPPING_C AS FAM_HX_MAPPING_C,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_GROUPER_ITEMS.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_GROUPER_ITEMS") }} RAW_GROUPER_ITEMS
    

{% if is_incremental() %}
    WHERE RAW_GROUPER_ITEMS.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_GROUPER_ITEMS.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        