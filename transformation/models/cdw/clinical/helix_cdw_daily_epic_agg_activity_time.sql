
--Model to load incremental data from AGG_ACTIVITY_TIME

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='AGG_ACTIVITY_TIME',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}",
    
    "DELETE FROM {{ this }} WHERE run_date BETWEEN date_trunc('YEAR', CURRENT_DATE) AND current_date"],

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




-- CTE to get the maximum existing RPT_ACTIVITY_ID from the target table
WITH max_existing_id AS (
    SELECT MAX(RPT_ACTIVITY_ID) AS max_id
    FROM  {{ source('helix_analytics_de_proj_cdw','AGG_ACTIVITY_TIME') }} -- This is the target table
),

-- CTE to perform all the necessary time-based aggregations
time_aggregations AS (
    SELECT
        -- Facility and ordering
        CASE
            WHEN a.ADMIT_FACILITY_ID IN (1, 2) THEN 'Hospital A'
			WHEN a.ADMIT_FACILITY_ID IN (3, 4) AND UPPER(TRIM(a.NATIVE_FACILITY_ID)) = 'CHAM' THEN 'Hospital B'
            ELSE 'Other Division'
        END AS facility,
        CASE
            WHEN a.ADMIT_FACILITY_ID IN (1, 2) THEN 1
			WHEN a.ADMIT_FACILITY_ID IN (3, 4) AND UPPER(TRIM(a.NATIVE_FACILITY_ID)) = 'CHAM' THEN 2
            ELSE 3
        END AS facility_order,
        NULL as care_center_order,
        NULL as care_center,
        a.DISCHARGE_NURSING_STATION_ID as nursing_station,

        -- YESTERDAY metrics
        SUM(CASE WHEN TO_DATE(a.discharged) = TO_DATE(DATEADD(DAY, -1, CURRENT_DATE)) AND HOUR(a.discharged) BETWEEN 0 AND 6 THEN 1 ELSE 0 END) AS yesterday_12_am_7_am,
        SUM(CASE WHEN TO_DATE(a.discharged) = TO_DATE(DATEADD(DAY, -1, CURRENT_DATE)) AND HOUR(a.discharged) BETWEEN 7 AND 10 THEN 1 ELSE 0 END) AS yesterday_7_am_11_am,
        SUM(CASE WHEN TO_DATE(a.discharged) = TO_DATE(DATEADD(DAY, -1, CURRENT_DATE)) AND HOUR(a.discharged) BETWEEN 11 AND 12 THEN 1 ELSE 0 END) AS yesterday_11_am_1_pm,
        SUM(CASE WHEN TO_DATE(a.discharged) = TO_DATE(DATEADD(DAY, -1, current_date)) AND HOUR(a.discharged) BETWEEN 13 AND 14 THEN 1 ELSE 0 END) AS yesterday_1_pm_3_pm,
        SUM(CASE WHEN TO_DATE(a.discharged) = TO_DATE(DATEADD(DAY, -1, CURRENT_DATE)) AND HOUR(a.discharged) BETWEEN 15 AND 16 THEN 1 ELSE 0 END) AS yesterday_3_pm_5_pm,
        SUM(CASE WHEN TO_DATE(a.discharged) = TO_DATE(DATEADD(DAY, -1, CURRENT_DATE)) AND HOUR(a.discharged) BETWEEN 17 AND 23 THEN 1 ELSE 0 END) AS yesterday_5_pm_12_am,
        AVG(CASE WHEN TO_DATE(a.discharged) = TO_DATE(DATEADD(DAY, -1, CURRENT_DATE)) THEN (HOUR(a.discharged)*3600 + MINUTE(a.discharged)*60 + SECOND(a.discharged)) ELSE NULL END) AS yesterday_average_time_float,
        TO_VARCHAR(DATEADD('second', yesterday_average_time_float, '1970-01-01 00:00:00.000'::timestamp_ntz), 'HH24:MI:SS') AS yesterday_average_time_char,

        -- MTD (Month-to-Date) metrics
        SUM(CASE WHEN TO_DATE(a.discharged) >= date_trunc('MONTH', CURRENT_DATE) AND HOUR(a.discharged) BETWEEN 0 AND 6 THEN 1 ELSE 0 END) AS mtd_12_am_7_am,
        SUM(CASE WHEN TO_DATE(a.discharged) >= date_trunc('MONTH', CURRENT_DATE) AND HOUR(a.discharged) BETWEEN 7 AND 10 THEN 1 ELSE 0 END) AS mtd_7_am_11_am,
        SUM(CASE WHEN TO_DATE(a.discharged) >= date_trunc('MONTH', CURRENT_DATE) AND HOUR(a.discharged) BETWEEN 11 AND 12 THEN 1 ELSE 0 END) AS mtd_11am_1pm,
        SUM(CASE WHEN TO_DATE(a.discharged) >= date_trunc('MONTH', CURRENT_DATE) AND HOUR(a.discharged) BETWEEN 13 AND 14 THEN 1 ELSE 0 END) AS mtd_1_pm_3_pm,
        SUM(CASE WHEN TO_DATE(a.discharged) >= date_trunc('MONTH', CURRENT_DATE) AND HOUR(a.discharged) BETWEEN 15 AND 16 THEN 1 ELSE 0 END) AS mtd_3_pm_5_pm,
        SUM(CASE WHEN TO_DATE(a.discharged) >= date_trunc('MONTH', CURRENT_DATE) AND HOUR(a.discharged) BETWEEN 17 AND 23 THEN 1 ELSE 0 END) AS mtd_5_pm_12_am,
        AVG(CASE WHEN TO_DATE(a.discharged) >= date_trunc('MONTH', CURRENT_DATE) THEN (HOUR(a.discharged)*3600 + MINUTE(a.discharged)*60 + SECOND(a.discharged)) ELSE NULL END) AS mtd_average_time_float,
        TO_VARCHAR(DATEADD('second', mtd_average_time_float, '1970-01-01 00:00:00.000'::timestamp_ntz), 'HH24:MI:SS') AS mtd_average_time_char,

        -- YTD (Year-to-Date) metrics
        SUM(CASE WHEN TO_DATE(a.discharged) >= date_trunc('YEAR', CURRENT_DATE) AND HOUR(a.discharged) BETWEEN 0 AND 6 THEN 1 ELSE 0 END) AS ytd_12_am_7_am,
        SUM(CASE WHEN TO_DATE(a.discharged) >= date_trunc('YEAR', CURRENT_DATE) AND HOUR(a.discharged) BETWEEN 7 AND 10 THEN 1 ELSE 0 END) AS ytd_7_am_11_am,
        SUM(CASE WHEN TO_DATE(a.discharged) >= date_trunc('YEAR', CURRENT_DATE) AND HOUR(a.discharged) BETWEEN 11 AND 12 THEN 1 ELSE 0 END) AS ytd_11_am_1_pm,
        SUM(CASE WHEN TO_DATE(a.discharged) >= date_trunc('YEAR', CURRENT_DATE) AND HOUR(a.discharged) BETWEEN 13 AND 14 THEN 1 ELSE 0 END) AS ytd_1_pm_3_pm,
        SUM(CASE WHEN TO_DATE(a.discharged) >= date_trunc('YEAR', CURRENT_DATE) AND HOUR(a.discharged) BETWEEN 15 AND 16 THEN 1 ELSE 0 END) AS ytd_3_pm_5_pm,
        SUM(CASE WHEN TO_DATE(a.discharged) >= date_trunc('YEAR', CURRENT_DATE) AND HOUR(a.discharged) BETWEEN 17 AND 23 THEN 1 ELSE 0 END) AS ytd_5_pm_12_am,
        AVG(CASE WHEN TO_DATE(a.discharged) >= date_trunc('YEAR', CURRENT_DATE) THEN (HOUR(a.discharged)*3600 + MINUTE(a.discharged)*60 + SECOND(a.discharged)) ELSE NULL END) AS ytd_average_time_float,
        TO_VARCHAR(DATEADD('second', ytd_average_time_float, '1970-01-01 00:00:00.000'::timestamp_ntz), 'HH24:MI:SS') AS ytd_average_time_char,

        -- System columns
        current_date as run_date,
        {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }},
        'AGG_ACTIVITY_TIME' as data_source_name
    FROM
    {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER') }} a
    WHERE
        a.discharged IS NOT NULL
        AND TO_DATE(a.discharged) BETWEEN date_trunc('YEAR', CURRENT_DATE) AND current_date
    GROUP BY
        facility, facility_order, care_center, nursing_station
),

final_union as (
SELECT
    (SELECT max_id FROM max_existing_id) + ROW_NUMBER() OVER (ORDER BY facility_order, care_center, nursing_station) AS RPT_ACTIVITY_ID,
    facility,
    care_center,
    nursing_station,
    yesterday_12_am_7_am,
    yesterday_7_am_11_am,
    yesterday_11_am_1_pm,
    yesterday_1_pm_3_pm,
    yesterday_3_pm_5_pm,
    yesterday_5_pm_12_am,
    yesterday_average_time_float,
    yesterday_average_time_char,
    mtd_12_am_7_am,
    mtd_7_am_11_am,
    mtd_11am_1pm,
    mtd_1_pm_3_pm,
    mtd_3_pm_5_pm,
    mtd_5_pm_12_am,
    mtd_average_time_float,
    mtd_average_time_char,
    ytd_12_am_7_am,
    ytd_7_am_11_am,
    ytd_11_am_1_pm,
    ytd_1_pm_3_pm,
    ytd_3_pm_5_pm,
    ytd_5_pm_12_am,
    ytd_average_time_float,
    ytd_average_time_char,
    run_date,
    facility_order,
    care_center_order,
    current_timestamp() AS LAST_MODIFIED_DATE,
   {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }},
    data_source_name
FROM time_aggregations
)

select * from final_union final

{% if is_incremental() %}
WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
