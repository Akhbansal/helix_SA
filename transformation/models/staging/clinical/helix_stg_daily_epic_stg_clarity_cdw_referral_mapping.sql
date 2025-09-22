
--Model to load incremental data from STG_CLARITY_CDW_REFERRAL_MAPPING

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CDW_REFERRAL_MAPPING',
    unique_key='ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_caboodle', 'RAW_AMBULATORY_REFERRALS_MAPPING'),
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
    RAW_AMBULATORY_REFERRALS_MAPPING.ID AS ID,
    RAW_AMBULATORY_REFERRALS_MAPPING.TARGET_MAPPING_ORDER AS TARGET_MAPPING_ORDER,
    RAW_AMBULATORY_REFERRALS_MAPPING."Target_CTB_1" AS TARGET_CTB_1,
    RAW_AMBULATORY_REFERRALS_MAPPING."Target_CTB_1_Spec" AS TARGET_CTB_1_SPEC,
    RAW_AMBULATORY_REFERRALS_MAPPING.CTB_1 AS CTB_1,
    RAW_AMBULATORY_REFERRALS_MAPPING."CTB_1_Spec" AS CTB_1_SPEC,
    RAW_AMBULATORY_REFERRALS_MAPPING."Service_Area" AS SERVICE_AREA,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_caboodle", "RAW_AMBULATORY_REFERRALS_MAPPING") }} RAW_AMBULATORY_REFERRALS_MAPPING
    

{% if is_incremental() %}
    Where   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        