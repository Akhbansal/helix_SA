--Model to load incremental data from STG_AVAILABILITY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_AVAILABILITY',
    unique_key='DEPARTMENT_ID',
    pre_hook=["{{ get_materialization() }}",
		"{{update_pre_data_load_task_run_stats(
			source('helix_analytics_de_proj_raw', 'RAW_AVAILABILITY'),
			this,
			var('batch_name'),
			model.original_file_path,
			''
		)}}","{{ set_query_tagging() }}", "TRUNCATE TABLE IF EXISTS {{ this }}"],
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
    RAW_AVAILABILITY.DEPARTMENT_ID AS DEPARTMENT_ID,
    RAW_AVAILABILITY.SLOT_BEGIN_TIME AS SLOT_BEGIN_TIME,
    RAW_AVAILABILITY.PROV_ID AS PROV_ID,
    RAW_AVAILABILITY.APPT_NUMBER AS APPT_NUMBER,
    RAW_AVAILABILITY.PAT_ID AS PAT_ID,
    RAW_AVAILABILITY.PAT_ENC_DATE_REAL AS PAT_ENC_DATE_REAL,
    RAW_AVAILABILITY.NUM_APTS_SCHEDULED AS NUM_APTS_SCHEDULED,
    RAW_AVAILABILITY.ORG_REG_OPENINGS AS ORG_REG_OPENINGS,
    RAW_AVAILABILITY.ORG_OVBK_OPENINGS AS ORG_OVBK_OPENINGS,
    RAW_AVAILABILITY.SLOT_LENGTH AS SLOT_LENGTH,
    RAW_AVAILABILITY.UNAVAILABLE_RSN_C AS UNAVAILABLE_RSN_C,
    RAW_AVAILABILITY.PRIVATE_YN AS PRIVATE_YN,
    RAW_AVAILABILITY.APPT_OVERBOOK_YN AS APPT_OVERBOOK_YN,
    RAW_AVAILABILITY.APPT_BLOCK_C AS APPT_BLOCK_C,
    RAW_AVAILABILITY.APPT_PRC_ID AS APPT_PRC_ID,
    RAW_AVAILABILITY.PAT_ENC_CSN_ID AS PAT_ENC_CSN_ID,
    RAW_AVAILABILITY.DAY_UNAVAIL_YN AS DAY_UNAVAIL_YN,
    RAW_AVAILABILITY.DAY_UNAVAIL_RSN_C AS DAY_UNAVAIL_RSN_C,
    RAW_AVAILABILITY.TIME_UNAVAIL_YN AS TIME_UNAVAIL_YN,
    RAW_AVAILABILITY.TIME_UNAVAIL_RSN_C AS TIME_UNAVAIL_RSN_C,
    RAW_AVAILABILITY.DAY_HELD_YN AS DAY_HELD_YN,
    RAW_AVAILABILITY.DAY_HELD_RSN_C AS DAY_HELD_RSN_C,
    RAW_AVAILABILITY.TIME_HELD_YN AS TIME_HELD_YN,
    RAW_AVAILABILITY.TIME_HELD_RSN_C AS TIME_HELD_RSN_C,
    RAW_AVAILABILITY.OUTSIDE_TEMPLATE_YN AS OUTSIDE_TEMPLATE_YN,
    RAW_AVAILABILITY.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_AVAILABILITY.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_AVAILABILITY") }} RAW_AVAILABILITY

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	