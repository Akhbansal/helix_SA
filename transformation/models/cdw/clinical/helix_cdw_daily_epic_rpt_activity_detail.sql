
--Model to load incremental data from RPT_ACTIVITY_DETAIL

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='RPT_ACTIVITY_DETAIL',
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
    FROM {{ source('helix_analytics_de_proj_cdw','RPT_ACTIVITY_DETAIL') }}  -- Assuming this is the target table
),

-- To count the total number of distinct discharge days for the YTD period
ytd_distinct_days AS (
    SELECT COUNT(DISTINCT TO_DATE(discharged)) AS total_days
    FROM {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER') }} 
    WHERE discharged IS NOT NULL
),

ytd_discharges_by_carecenter AS (
    SELECT
        CASE
            WHEN a.ADMIT_FACILITY_ID IN (1, 2) THEN 1
			WHEN a.ADMIT_FACILITY_ID IN (3, 4) AND UPPER(TRIM(a.NATIVE_FACILITY_ID)) = 'CHAM' THEN 2
            ELSE 3
        END AS division_order,
        CASE
            WHEN a.ADMIT_FACILITY_ID IN (1, 2) THEN 'Hospital A'
			WHEN a.ADMIT_FACILITY_ID IN (3, 4) AND UPPER(TRIM(a.NATIVE_FACILITY_ID)) = 'CHAM' THEN 'Hospital B'
            ELSE 'Other Division'
        END AS division,
        'YTD Discharges by Carecenter' AS record_type,
        NULL as care_center, -- Care Center column is not available in the source table
        sum(case when DAYOFWEEKISO(discharged) = 6 then 1 else 0 end) AS saturday,
        sum(case when DAYOFWEEKISO(discharged) = 7 then 1 else 0 end) AS sunday,
        sum(case when DAYOFWEEKISO(discharged) = 1 then 1 else 0 end) AS monday,
        sum(case when DAYOFWEEKISO(discharged) = 2 then 1 else 0 end) AS tuesday,
        sum(case when DAYOFWEEKISO(discharged) = 3 then 1 else 0 end) AS wednesday,
        sum(case when DAYOFWEEKISO(discharged) = 4 then 1 else 0 end) AS thursday,
        sum(case when DAYOFWEEKISO(discharged) = 5 then 1 else 0 end) AS friday,
        count(inpatient_id_sk) as ytd_total,
        null as prior_year,
        null as month_to_date,
        null as length_of_stay_prior_year_average,
        null as length_of_stay_mtd_average,
        null as length_of_stay_ytd_average,
        null as prior_year_length_of_stay,
        null as mtd_length_of_stay,
        null as ytd_length_of_stay,
        '20240801' as run_date,
   {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }},
        'ACTIVITYRPT_DETAIL' as data_source_name
    FROM
        {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER') }}  a
    WHERE
        a.discharged IS NOT NULL
    GROUP BY
        division_order,
        division
),

final_union as (
SELECT
    (SELECT max_id FROM max_existing_id) + ROW_NUMBER() OVER (ORDER BY division_order) AS RPT_ACTIVITY_ID,
    division,
    record_type,
    care_center,
    saturday,
    sunday,
    monday,
    tuesday,
    wednesday,
    thursday,
    friday,
    ytd_total,
    round(ytd_total / (SELECT total_days FROM ytd_distinct_days), 5) as ytd_average,
    prior_year,
    month_to_date,
    length_of_stay_prior_year_average,
    length_of_stay_mtd_average,
    length_of_stay_ytd_average,
    prior_year_length_of_stay,
    mtd_length_of_stay,
    ytd_length_of_stay,
    run_date,
    division_order,
    NULL as care_center_order,
    current_date () AS LAST_MODIFIED_DATE,
   {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }},
    data_source_name
FROM ytd_discharges_by_carecenter
)

select * from final_union final

{% if is_incremental() %}
WHERE final.LAST_MODIFIED_DATE > (select COALESCE(max(RPT_ACTIVITY_DETAIL.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
