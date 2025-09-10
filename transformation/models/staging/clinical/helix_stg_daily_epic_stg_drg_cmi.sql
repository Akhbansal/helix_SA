
--Model to load incremental data from STG_DRG_CMI

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_DRG_CMI',
    unique_key=['DRG_CMI_ID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_DRG_CMI'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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
RAW_DRG_CMI.DRG_CMI_ID AS DRG_CMI_ID,
RAW_DRG_CMI.NATIVE_DRG_CMI_ID AS NATIVE_DRG_CMI_ID,
RAW_DRG_CMI.DRG_CODE AS DRG_CODE,
RAW_DRG_CMI.DRG_NUMERATOR AS DRG_NUMERATOR,
RAW_DRG_CMI.DRG_DESCRIPTION AS DRG_DESCRIPTION,
RAW_DRG_CMI.DRG_GROUP AS DRG_GROUP,
RAW_DRG_CMI.DRG_PRODUCT AS DRG_PRODUCT,
RAW_DRG_CMI.DRG_PROGRAM AS DRG_PROGRAM,
RAW_DRG_CMI.DRG_CARE_LEVEL AS DRG_CARE_LEVEL,
RAW_DRG_CMI.DRG_MED_SURG AS DRG_MED_SURG,
RAW_DRG_CMI.DRG_GROUP_SUMMARY_ID AS DRG_GROUP_SUMMARY_ID,
RAW_DRG_CMI.DRG_GROUP_SUMMARY_DESCRIPTION AS DRG_GROUP_SUMMARY_DESCRIPTION,
RAW_DRG_CMI.DRG_EFFECTIVE_DATE AS DRG_EFFECTIVE_DATE,
RAW_DRG_CMI.DRG_WEIGHT AS DRG_WEIGHT,
RAW_DRG_CMI.TARGET_DRG_GROUP_ABBREVIATION AS TARGET_DRG_GROUP_ABBREVIATION,
RAW_DRG_CMI.TARGET_DRG_GROUP_DESCRIPTION AS TARGET_DRG_GROUP_DESCRIPTION,
RAW_DRG_CMI.DRG_VOLUME_RANK AS DRG_VOLUME_RANK,
RAW_DRG_CMI.MODIFIED_DATE AS MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_DRG_CMI") }} RAW_DRG_CMI
    

{% if is_incremental() %}
    WHERE RAW_DRG_CMI.MODIFIED_DATE > (select COALESCE(max(MODIFIED_DATE), '1900-01-01') from {{this}})
         AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
