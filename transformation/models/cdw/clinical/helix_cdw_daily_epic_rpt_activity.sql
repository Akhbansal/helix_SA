
--Model to load incremental data from RPT_ACTIVITY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='RPT_ACTIVITY',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}","TRUNCATE TABLE {{ this }}"],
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
    FROM HELIX_DB_CDW_DEV.CDW_CLINICAL.RPT_ACTIVITY
),

daily_discharges AS (
    -- Aggregate daily discharges by division to populate the SAT-FRI columns
    SELECT
        -- These columns are added to match the final table DDL
        CASE
            WHEN a.ADMIT_FACILITY_ID IN (1, 2) THEN 1
            WHEN a.ADMIT_FACILITY_ID IN (3, 4) AND UPPER(TRIM(a.NATIVE_FACILITY_ID)) = 'CHAM' THEN 2
            ELSE 3
        END AS division_order,
        1 AS record_type_order,
        'Daily' AS record_group,
        CASE
            WHEN a.ADMIT_FACILITY_ID IN (1, 2) THEN 'Hospital A'
            WHEN a.ADMIT_FACILITY_ID IN (3, 4) AND UPPER(TRIM(a.NATIVE_FACILITY_ID)) = 'CHAM' THEN 'Hospital B'
            ELSE 'Other Division'
        END AS division,
        'YTD Avg Discharges' AS record_type,
        SUM(CASE WHEN DAYOFWEEKISO(discharged) = 6 THEN 1 ELSE 0 END) AS saturday,
        SUM(CASE WHEN DAYOFWEEKISO(discharged) = 7 THEN 1 ELSE 0 END) AS sunday,
        SUM(CASE WHEN DAYOFWEEKISO(discharged) = 1 THEN 1 ELSE 0 END) AS monday,
        SUM(CASE WHEN DAYOFWEEKISO(discharged) = 2 THEN 1 ELSE 0 END) AS tuesday,
        SUM(CASE WHEN DAYOFWEEKISO(discharged) = 3 THEN 1 ELSE 0 END) AS wednesday,
        SUM(CASE WHEN DAYOFWEEKISO(discharged) = 4 THEN 1 ELSE 0 END) AS thursday,
        SUM(CASE WHEN DAYOFWEEKISO(discharged) = 5 THEN 1 ELSE 0 END) AS friday,
        COUNT(inpatient_id_sk) as ytd_total,
        {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }},
        'FACT_INPATIENT_ENCOUNTER' as data_source_name
    FROM
       {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER') }}  a
    WHERE
        TO_DATE(a.discharged) between date_trunc('YEAR', CURRENT_DATE) and CURRENT_DATE
    GROUP BY
        division, record_group, division_order, record_type_order
),

daily_targets AS (
    -- Aggregate target discharges to populate the daily columns
    SELECT
        -- These columns are added to match the final table DDL
        CASE
            WHEN a.FACILITY_ID IN (1, 2) THEN 1
            WHEN a.FACILITY_ID IN (3, 4) THEN 2
            ELSE 3
        END AS division_order,
        2 AS record_type_order,
        'Daily' AS record_group,
        CASE
            WHEN a.FACILITY_ID IN (1, 2) THEN 'Hospital A'
            WHEN a.FACILITY_ID IN (3, 4) THEN 'Hospital B'
            ELSE 'Other Division'
        END AS division,
        'Target Discharges' AS record_type,
        SUM(CASE WHEN DAYOFWEEKISO(BUDGET_DATE) = 6 THEN DISCHARGE_BUDGET ELSE 0 END) AS saturday,
        SUM(CASE WHEN DAYOFWEEKISO(BUDGET_DATE) = 7 THEN DISCHARGE_BUDGET ELSE 0 END) AS sunday,
        SUM(CASE WHEN DAYOFWEEKISO(BUDGET_DATE) = 1 THEN DISCHARGE_BUDGET ELSE 0 END) AS monday,
        SUM(CASE WHEN DAYOFWEEKISO(BUDGET_DATE) = 2 THEN DISCHARGE_BUDGET ELSE 0 END) AS tuesday,
        SUM(CASE WHEN DAYOFWEEKISO(BUDGET_DATE) = 3 THEN DISCHARGE_BUDGET ELSE 0 END) AS wednesday,
        SUM(CASE WHEN DAYOFWEEKISO(BUDGET_DATE) = 4 THEN DISCHARGE_BUDGET ELSE 0 END) AS thursday,
        SUM(CASE WHEN DAYOFWEEKISO(BUDGET_DATE) = 5 THEN DISCHARGE_BUDGET ELSE 0 END) AS friday,
        null as ytd_total,
       {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }},
        'FACT_BUDGET_INPATIENT_DAILY' as data_source_name
    FROM
    {{ source('helix_analytics_de_proj_cdw','FACT_BUDGET_INPATIENT_DAILY') }} a
    WHERE
        TO_DATE(a.BUDGET_DATE) between (case when dayofweek(current_date) = 6 then current_date
    else next_day(current_date, 'SAT')-7 END) and current_date
    GROUP BY
        division, record_group, division_order, record_type_order
),

union_data AS (
    -- Combine all data into a single result set
    SELECT * FROM daily_discharges
    UNION ALL
    SELECT * FROM daily_targets
),

-- Final query to generate RPT_ACTIVITY_ID and union the different metrics into the final table format
final_union as (
SELECT
    -- Generate RPT_ACTIVITY_ID using the max existing ID + row number
    (SELECT max_id FROM max_existing_id) + ROW_NUMBER() OVER (ORDER BY division_order, record_type_order) AS RPT_ACTIVITY_ID,
    division_order,
    record_type_order,
    division,
    record_type,
    saturday,
    sunday,
    monday,
    tuesday,
    wednesday,
    thursday,
    friday,
    ytd_total,
    round(ytd_total / (DATEDIFF('day', (case when dayofweek(current_date) = 6 then current_date
    else next_day(current_date, 'SAT')-7 END), current_date) + 1), 5) as ytd_average,
    null as prior_year,
    current_date as run_date,
    record_group,
    current_timestamp() AS LAST_MODIFIED_DATE,
   {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }},
    data_source_name
FROM union_data
)

select * from final_union final

{% if is_incremental() %}
WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
