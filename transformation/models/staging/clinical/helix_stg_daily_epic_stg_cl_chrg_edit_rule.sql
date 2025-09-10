
--Model to load incremental data from STG_CL_CHRG_EDIT_RULE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CL_CHRG_EDIT_RULE',
    unique_key="RULE_ID",
    pre_hook=["{{ get_materialization() }}",								
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CL_CHRG_EDIT_RULE'),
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
    RAW_CL_CHRG_EDIT_RULE.RULE_ID AS RULE_ID,
    RAW_CL_CHRG_EDIT_RULE.RULE_NAME AS RULE_NAME,
    RAW_CL_CHRG_EDIT_RULE.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_CL_CHRG_EDIT_RULE.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_CL_CHRG_EDIT_RULE.DISPLAY_NAME AS DISPLAY_NAME,
    RAW_CL_CHRG_EDIT_RULE.RPT_DISPLAY_PP_ID AS RPT_DISPLAY_PP_ID,
    RAW_CL_CHRG_EDIT_RULE.RULE_DESCRIP_STRING AS RULE_DESCRIP_STRING,
    RAW_CL_CHRG_EDIT_RULE.PERF_MEASURE_C AS PERF_MEASURE_C,
																													  
    RAW_CL_CHRG_EDIT_RULE.RULE_RETURN_TYPE_C AS RULE_RETURN_TYPE_C,
																																 
    RAW_CL_CHRG_EDIT_RULE.NETWORKED_INI AS NETWORKED_INI,
    RAW_CL_CHRG_EDIT_RULE.NETWORKED_ITEM AS NETWORKED_ITEM,
    RAW_CL_CHRG_EDIT_RULE.OVRIDE_STATUS_C AS OVRIDE_STATUS_C,
    RAW_CL_CHRG_EDIT_RULE.OVRIDE_CONTEXT AS OVRIDE_CONTEXT,
																		 
    RAW_CL_CHRG_EDIT_RULE.OVRIDE_PARENT_ID AS OVRIDE_PARENT_ID,
    RAW_CL_CHRG_EDIT_RULE.OVRIDE_INSTANT_TM AS OVRIDE_INSTANT_TM,
    RAW_CL_CHRG_EDIT_RULE.OVERRIDABLE_YN AS OVERRIDABLE_YN,
    RAW_CL_CHRG_EDIT_RULE.RULE_ACTIVITY AS RULE_ACTIVITY,
    RAW_CL_CHRG_EDIT_RULE.RULE_PATLIST_COL_ID AS RULE_PATLIST_COL_ID,
    RAW_CL_CHRG_EDIT_RULE.EFF_DATE AS EFF_DATE,
    RAW_CL_CHRG_EDIT_RULE.DESCRIPTION AS DESCRIPTION,
    RAW_CL_CHRG_EDIT_RULE.DEPEND_FINAL_YN AS DEPEND_FINAL_YN,
    RAW_CL_CHRG_EDIT_RULE.RULE_CONTEXT_ID AS RULE_CONTEXT_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CL_CHRG_EDIT_RULE.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CL_CHRG_EDIT_RULE") }} RAW_CL_CHRG_EDIT_RULE
    

{% if is_incremental() %}
    -- WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_CL_CHRG_EDIT_RULE.RULE_ID) = lower(C.RULE_ID))
    WHERE RAW_CL_CHRG_EDIT_RULE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CL_CHRG_EDIT_RULE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}