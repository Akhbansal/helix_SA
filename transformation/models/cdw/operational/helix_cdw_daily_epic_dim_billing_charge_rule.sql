
--Model to load incremental data from DIM_BILLING_CHARGE_RULE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_BILLING_CHARGE_RULE',
    unique_key="NATIVE_CHARGE_RULE_ID",
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CL_CHRG_EDIT_RULE'),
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
    COALESCE(
            (SELECT MAX(DIM_BILLING_CHARGE_RULE.CHARGE_RULE_ID)
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_BILLING_CHARGE_RULE')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY RULE_ID) AS CHARGE_RULE_ID,
    STG_CL_CHRG_EDIT_RULE.RULE_ID AS NATIVE_CHARGE_RULE_ID,
    
  CASE WHEN STG_CL_CHRG_EDIT_RULE.RULE_NAME IS NULL THEN 'BLANK'
  WHEN LTRIM(RTRIM(STG_CL_CHRG_EDIT_RULE.RULE_NAME))='' THEN ''
  ELSE STG_CL_CHRG_EDIT_RULE.RULE_NAME END AS RULE_NAME,
  CASE WHEN STG_CL_CHRG_EDIT_RULE.DISPLAY_NAME IS NULL THEN 'BLANK'
  WHEN LTRIM(RTRIM(STG_CL_CHRG_EDIT_RULE.DISPLAY_NAME))='' THEN ''
  ELSE STG_CL_CHRG_EDIT_RULE.DISPLAY_NAME END AS DISPLAY_NAME,
  STG_CL_CHRG_EDIT_RULE.RPT_DISPLAY_PP_ID AS NATIVE_RPT_DISPLAY_PP_ID,
    STG_CL_CHRG_EDIT_RULE.RULE_DESCRIP_STRING AS RULE_DESCRIPTION_STRING,
    STG_CL_CHRG_EDIT_RULE.PERF_MEASURE_C AS PERF_MEASURE_CODE,
    NULL AS PERF_MEASURE_DESCRIPTION,
    STG_CL_CHRG_EDIT_RULE.RULE_RETURN_TYPE_C AS RULE_RETURN_TYPE_CODE,
    NULL AS RULE_RETURN_TYPE_DESCRIPTION,
    STG_CL_CHRG_EDIT_RULE.NETWORKED_INI AS NETWORKED_INI,
    STG_CL_CHRG_EDIT_RULE.NETWORKED_ITEM AS NETWORKED_ITEM,
    STG_CL_CHRG_EDIT_RULE.OVRIDE_STATUS_C AS OVRIDE_STATUS_CODE,
    '' AS OVRIDE_STATUS_DESCRIPTION,
    STG_CL_CHRG_EDIT_RULE.OVRIDE_CONTEXT AS OVERRIDE_CONTEXT,
    STG_CL_CHRG_EDIT_RULE.OVRIDE_PARENT_ID AS NATIVE_OVRIDE_PARENT_ID,
    STG_CL_CHRG_EDIT_RULE.OVRIDE_INSTANT_TM AS OVRIDE_INSTANT_TIME,
    STG_CL_CHRG_EDIT_RULE.OVERRIDABLE_YN AS IS_OVERRIDABLE_YN,
    STG_CL_CHRG_EDIT_RULE.RULE_ACTIVITY AS RULE_ACTIVITY,
    STG_CL_CHRG_EDIT_RULE.RULE_PATLIST_COL_ID AS NATIVE_RULE_PATLIST_COL_ID,
    STG_CL_CHRG_EDIT_RULE.EFF_DATE AS EFFECTIVE_DATE,
    STG_CL_CHRG_EDIT_RULE.DESCRIPTION AS DESCRIPTION,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CL_CHRG_EDIT_RULE.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_cl_chrg_edit_rule") }} STG_CL_CHRG_EDIT_RULE
    


{% if is_incremental() %}
    -- WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_CL_CHRG_EDIT_RULE.RULE_ID) = lower(C.NATIVE_CHARGE_RULE_ID))
    WHERE STG_CL_CHRG_EDIT_RULE.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_BILLING_CHARGE_RULE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        