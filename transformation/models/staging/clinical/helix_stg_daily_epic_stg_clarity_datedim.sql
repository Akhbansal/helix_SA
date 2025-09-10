
--Model to load incremental data from STG_CLARITY_DATEDIM

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_DATEDIM',
    unique_key='DATE_KEY',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_caboodle', 'RAW_DATEDIM'),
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
    
    RAW_DATEDIM.DATE_KEY AS DATE_KEY,
    RAW_DATEDIM.ACTUAL_DATE AS ACTUAL_DATE,
    RAW_DATEDIM.CHARACTER_DATE AS CHARACTER_DATE,
    RAW_DATEDIM.DAY_OF_MONTH AS DAY_OF_MONTH,
    RAW_DATEDIM.MONTH_OF_YEAR AS MONTH_OF_YEAR,
    RAW_DATEDIM.YEAR_NUMBER AS YEAR_NUMBER,
    RAW_DATEDIM.DAY_OF_WEEK AS DAY_OF_WEEK,
    RAW_DATEDIM.WEEK_OF_YEAR AS WEEK_OF_YEAR,
    RAW_DATEDIM.DAY_OF_YEAR AS DAY_OF_YEAR,
    RAW_DATEDIM.MONTH_NAME AS MONTH_NAME,
    RAW_DATEDIM.MONTH_SHORT_NAME_ABBV AS MONTH_SHORT_NAME_ABBV,
    RAW_DATEDIM.MONTH_SHORT_NAME AS MONTH_SHORT_NAME,
    RAW_DATEDIM.MONTH_ORDER AS MONTH_ORDER,
    RAW_DATEDIM.QUARTER_NUMBER AS QUARTER_NUMBER,
    RAW_DATEDIM.QUARTER_NAME AS QUARTER_NAME,
    RAW_DATEDIM.PERIOD_NUMBER AS PERIOD_NUMBER,
    RAW_DATEDIM.PERIOD_DASH AS PERIOD_DASH,
    RAW_DATEDIM.QUARTER_DASH AS QUARTER_DASH,
    RAW_DATEDIM.DATE_NAME AS DATE_NAME,
    RAW_DATEDIM.YEAR_TEXT AS YEAR_TEXT,
    RAW_DATEDIM.WEEKLY_PERIOD AS WEEKLY_PERIOD,
    RAW_DATEDIM.MONTHLY_PERIOD AS MONTHLY_PERIOD,
    RAW_DATEDIM.YEARLY_PERIOD AS YEARLY_PERIOD,
    RAW_DATEDIM.WEEKDAY_INDICATOR AS WEEKDAY_INDICATOR,
    RAW_DATEDIM.TODAY_ID AS TODAY_ID,
    RAW_DATEDIM.WORK_WEEK_YEAR AS WORK_WEEK_YEAR,
    RAW_DATEDIM.WORK_WEEK_OF_YEAR AS WORK_WEEK_OF_YEAR,
    RAW_DATEDIM.WORK_WEEKLY_PERIOD AS WORK_WEEKLY_PERIOD,
    RAW_DATEDIM.WORK_WEEKEND_START AS WORK_WEEKEND_START,
    RAW_DATEDIM.WORK_WEEKEND_PERIOD AS WORK_WEEKEND_PERIOD,
    RAW_DATEDIM.CMS_MONTH_OF_YEAR AS CMS_MONTH_OF_YEAR,
    RAW_DATEDIM.YEAR_MONTH AS YEAR_MONTH,
    RAW_DATEDIM.CMS_YEAR AS CMS_YEAR,
    RAW_DATEDIM.CMS_QUARTER AS CMS_QUARTER,
    RAW_DATEDIM.CMS_QUARTER_NAME AS CMS_QUARTER_NAME,
    RAW_DATEDIM.BUSINESS_DAY_OF_WEEK_SORT AS BUSINESS_DAY_OF_WEEK_SORT,
    RAW_DATEDIM.BUSINESS_WEEKLY_PERIOD AS BUSINESS_WEEKLY_PERIOD,
    RAW_DATEDIM.IS_HOLIDAY AS IS_HOLIDAY,
    RAW_DATEDIM.HOLIDAY_DESCRIPTION AS HOLIDAY_DESCRIPTION,
    RAW_DATEDIM.IS_WPH_HOLIDAY AS IS_WPH_HOLIDAY,
    'EPIC' AS DATA_SOURCE_NAME,
    sysdate() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_caboodle", "RAW_DATEDIM") }} RAW_DATEDIM
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_DATEDIM.DATE_KEY) = lower(C.DATE_KEY))
    AND  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        