--Model to load incremental data from STG_DATEDIM

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    alias='STG_DATEDIM',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_DATEDIM'),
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
    DATEDIM.DATE_KEY AS DATE_KEY,
    DATEDIM.ACTUAL_DATE AS ACTUAL_DATE,
    DATEDIM.CHARACTER_DATE AS CHARACTER_DATE,
    DATEDIM.DAY_OF_MONTH AS DAY_OF_MONTH,
    DATEDIM.MONTH_OF_YEAR AS MONTH_OF_YEAR,
    DATEDIM.YEAR_NUMBER AS YEAR_NUMBER,
    DATEDIM.DAY_OF_WEEK AS DAY_OF_WEEK,
    DATEDIM.WEEK_OF_YEAR AS WEEK_OF_YEAR,
    DATEDIM.DAY_OF_YEAR AS DAY_OF_YEAR,
    DATEDIM.MONTH_NAME AS MONTH_NAME,
    DATEDIM.MONTH_SHORT_NAME_ABBV AS MONTH_SHORT_NAME_ABBV,
    DATEDIM.MONTH_SHORT_NAME AS MONTH_SHORT_NAME,
    DATEDIM.MONTH_ORDER AS MONTH_ORDER,
    DATEDIM.QUARTER_NUMBER AS QUARTER_NUMBER,
    DATEDIM.QUARTER_NAME AS QUARTER_NAME,
    DATEDIM.PERIOD_NUMBER AS PERIOD_NUMBER,
    DATEDIM.PERIOD_DASH AS PERIOD_DASH,
    DATEDIM.QUARTER_DASH AS QUARTER_DASH,
    DATEDIM.DATE_NAME AS DATE_NAME,
    DATEDIM.YEAR_TEXT AS YEAR_TEXT,
    DATEDIM.WEEKLY_PERIOD AS WEEKLY_PERIOD,
    DATEDIM.MONTHLY_PERIOD AS MONTHLY_PERIOD,
    DATEDIM.YEARLY_PERIOD AS YEARLY_PERIOD,
    DATEDIM.WEEKDAY_INDICATOR AS WEEKDAY_INDICATOR,
    DATEDIM.TODAY_ID AS TODAY_ID,
    DATEDIM.WORK_WEEK_YEAR AS WORK_WEEK_YEAR,
    DATEDIM.WORK_WEEK_OF_YEAR AS WORK_WEEK_OF_YEAR,
    DATEDIM.WORK_WEEKLY_PERIOD AS WORK_WEEKLY_PERIOD,
    DATEDIM.WORK_WEEKEND_START AS WORK_WEEKEND_START,
    DATEDIM.WORK_WEEKEND_PERIOD AS WORK_WEEKEND_PERIOD,
    DATEDIM.CMS_MONTH_OF_YEAR AS CMS_MONTH_OF_YEAR,
    DATEDIM.YEAR_MONTH AS YEAR_MONTH,
    DATEDIM.CMS_YEAR AS CMS_YEAR,
    DATEDIM.CMS_QUARTER AS CMS_QUARTER,
    DATEDIM.CMS_QUARTER_NAME AS CMS_QUARTER_NAME,
    DATEDIM.BUSINESS_DAY_OF_WEEK_SORT AS BUSINESS_DAY_OF_WEEK_SORT,
    DATEDIM.BUSINESS_WEEKLY_PERIOD AS BUSINESS_WEEKLY_PERIOD,
    DATEDIM.IS_HOLIDAY AS IS_HOLIDAY,
    DATEDIM.HOLIDAY_DESCRIPTION AS HOLIDAY_DESCRIPTION,
    DATEDIM.IS_WPH_HOLIDAY AS IS_WPH_HOLIDAY,
    DATEDIM.LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_DATEDIM") }} DATEDIM
    

{% if is_incremental() %}
    WHERE DATEDIM.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

