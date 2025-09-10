
--Model to load incremental data from DIM_REFERRAL_AGENCY
-- it should run after STG_CLARITY_ZC_STATE is created
--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_REFERRAL_AGENCY',
    unique_key='EPIC_POS_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_POS'),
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
    STG_CLARITY_POS.ADDRESS_LINE_2 AS ADDRESS_2,
    COALESCE(POS_NAME, 'BLANK') AS REFERRAL_AGENCY_DESCRIPTION,
    POS_ID AS NATIVE_REFERRAL_AGENCY_ID,
    STG_CLARITY_POS.POS_ID AS EPIC_POS_ID,
    -- (select CASE WHEN MAX(REFERRAL_AGENCY_ID_SK)=null THEN 1 ELSE MAX(REFERRAL_AGENCY_ID_SK)+1 END 
    -- AS REFERRAL_AGENCY_ID_SK from {{this}}) AS REFERRAL_AGENCY_ID_SK,
    COALESCE(
            (SELECT MAX(EPIC_POS_ID) 
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_REFERRAL_AGENCY')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY EPIC_POS_ID) AS REFERRAL_AGENCY_ID_SK,

    STG_CLARITY_POS.ADDRESS_LINE_1 AS ADDRESS_1,
    STG_CLARITY_POS.POS_TYPE AS REFERRAL_AGENCY_TYPE_DESCRIPTION,
    
    NULL AS EPIC_REF_AGENCY_CODE,
    'Clarity' AS SOURCE_SYSTEM,
    STG_CLARITY_POS.POS_TYPE_C AS NATIVE_REF_AGENCY_TYPE_ID,
    STG_CLARITY_POS.POS_LOC_IS_OUTSIDE_YN AS POS_LOCATION_IS_OUTSIDE,
    STG_CLARITY_POS.ZIP AS ZIP_CODE,
    STG_CLARITY_ZC_STATE.ABBR AS STATE,
    STG_CLARITY_POS.CITY AS CITY,
    STG_CLARITY_POS.PHONE AS PHONE_NUMBER,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_POS.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
   
FROM
    {{ ref('helix_stg_daily_epic_stg_clarity_pos') }} STG_CLARITY_POS
    LEFT JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_STATE') }} STG_CLARITY_ZC_STATE 
    ON STG_CLARITY_ZC_STATE.STATE_C = STG_CLARITY_POS.STATE_C


{% if is_incremental() %}
    WHERE STG_CLARITY_POS.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

