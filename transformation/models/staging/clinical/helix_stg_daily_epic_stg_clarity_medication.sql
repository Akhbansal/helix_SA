
--Model to load incremental data from STG_CLARITY_MEDICATION

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_MEDICATION',
    unique_key='MEDICATION_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_MEDICATION'),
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
    RAW_CLARITY_MEDICATION.MEDICATION_ID AS MEDICATION_ID,
    RAW_CLARITY_MEDICATION.NAME AS NAME,
    RAW_CLARITY_MEDICATION.THERA_CLASS_C AS THERA_CLASS_C,
    RAW_CLARITY_MEDICATION.PHARM_CLASS_C AS PHARM_CLASS_C,
    RAW_CLARITY_MEDICATION.PHARM_SUBCLASS_C AS PHARM_SUBCLASS_C,
    RAW_CLARITY_MEDICATION.SIMPLE_GENERIC_C AS SIMPLE_GENERIC_C,
    RAW_CLARITY_MEDICATION.COST AS COST,
    RAW_CLARITY_MEDICATION.GENERIC_NAME AS GENERIC_NAME,
    RAW_CLARITY_MEDICATION.GPI AS GPI,
    RAW_CLARITY_MEDICATION.STRENGTH AS STRENGTH,
    RAW_CLARITY_MEDICATION.FORM AS FORM,
    RAW_CLARITY_MEDICATION.ROUTE AS ROUTE,
    RAW_CLARITY_MEDICATION.CONTROLLED_MED_YN AS CONTROLLED_MED_YN,
    RAW_CLARITY_MEDICATION.DEA_CLASS_CODE_C AS DEA_CLASS_CODE_C,
    RAW_CLARITY_MEDICATION.RECORD_STATE AS RECORD_STATE,
    RAW_CLARITY_MEDICATION.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_CLARITY_MEDICATION.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_CLARITY_MEDICATION.INVESTIGATL_MED_YN AS INVESTIGATL_MED_YN,
    RAW_CLARITY_MEDICATION.DAY_SUP_ENABLE_YN AS DAY_SUP_ENABLE_YN,
    RAW_CLARITY_MEDICATION.EQUIP_STATUS_YN AS EQUIP_STATUS_YN,
    RAW_CLARITY_MEDICATION.MED_IS_CONFIGURED_C AS MED_IS_CONFIGURED_C,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_MEDICATION.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_MEDICATION") }} RAW_CLARITY_MEDICATION
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_MEDICATION.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_MEDICATION.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        