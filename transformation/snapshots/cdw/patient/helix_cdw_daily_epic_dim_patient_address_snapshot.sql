{% snapshot helix_cdw_daily_epic_dim_patient_address_snapshot %}

    {{ 
        config(
        alias='DIM_PATIENT_ADDRESS',
        unique_key= ['PATIENT_ID'],
        strategy='check',
        invalidate_hard_deletes = True,
        check_cols=["INPUT_ADDRESS_LINE_1, INPUT_ADDRESS_LINE_2, INPUT_CITY, STATE_ID, INPUT_ZIP_CODE"],
        pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_PATIENT'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","{{set_query_tagging()}}"],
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
        ])
    }}


WITH CTE1 AS
(
  SELECT *,
  ADD_LINE_1 ||
    CASE WHEN ADD_LINE_2 IS NOT NULL THEN ', ' || ADD_LINE_2 ELSE '' END ||
    ', ' || CITY AS ADDRESS_INPUT
FROM {{ ref('helix_stg_daily_epic_stg_clarity_patient') }}
WHERE ADD_LINE_1 IS NOT NULL
),
cte as(
select * from cte1 where address_input is not null --order by address_input limit 100 -- to be removed
),
unioned AS (
    SELECT
        STG_CLARITY_PATIENT.EPIC_PAT_ID AS NATIVE_EPIC_PATIENT_ID,
        STG_CLARITY_PATIENT.PAT_ID AS PATIENT_ID,
        STG_CLARITY_PATIENT.ADD_LINE_1 AS INPUT_ADDRESS_LINE_1,
        STG_CLARITY_PATIENT.ADD_LINE_2 AS INPUT_ADDRESS_LINE_2,
        STG_CLARITY_PATIENT.CITY AS INPUT_CITY,
        STG_CLARITY_ZC_STATE.INTERNAL_ID AS STATE_ID,
        STG_CLARITY_PATIENT.ZIP AS INPUT_ZIP_CODE,
        STG_CLARITY_PATIENT.ADD_LINE_1 AS STANDARD_ADDRESS_LINE_1,
        STG_CLARITY_PATIENT.ADD_LINE_2 AS STANDARD_ADDRESS_LINE_2,
        STG_CLARITY_PATIENT.CITY AS STANDARD_CITY,
        STG_CLARITY_ZC_STATE.INTERNAL_ID AS STANDARD_STATE_ID,
        STG_CLARITY_PATIENT.ZIP AS STANDARD_ZIP_CODE,
        geo.latitude AS STANDARD_LATITUDE,
        geo.longitude AS STANDARD_LONGITUDE,
        current_date AS ADDRESS_FROM_DATE,
        TO_DATE('9999-12-31', 'YYYY-MM-DD') AS ADDRESS_TO_DATE,
        'Y' AS IS_VALID_ADDRESS,
        NULL AS ORG_MATCH_CODE,
        NULL AS ORG_LOCATION_CODE,
        NULL AS STANDARD_LOCATION_CODE,
        NULL AS MAILABILITY_SCORE,
        NULL AS IS_ACTIVE,
        NULL AS ORG_LONGITUDE,
        NULL AS ORG_LATITUDE,
        NULL AS CENSUS_BLOCK,
        NULL AS CENSUS_TRACT,
        NULL AS STANDARDIZED_ADDRESS,
        NULL AS CENSUS_BLOCK_GROUP,
        'EPIC' AS DATA_SOURCE_NAME,
        STG_CLARITY_PATIENT.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
        {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    FROM CTE STG_CLARITY_PATIENT
    LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_zc_state')}} STG_CLARITY_ZC_STATE 
        ON STG_CLARITY_PATIENT.STATE_C = STG_CLARITY_ZC_STATE.STATE_C,
    TABLE({{ var('udf_database') }}.{{ var('udf_schema') }}.geocode_address_batch(STG_CLARITY_PATIENT.address_input)) AS geo

    UNION ALL

    SELECT
        STG_CLARITY_PATIENT.EPIC_PAT_ID AS NATIVE_EPIC_PATIENT_ID,
        STG_CLARITY_PATIENT.PAT_ID AS PATIENT_ID,
        STG_CLARITY_PATIENT.ADD_LINE_1 AS INPUT_ADDRESS_LINE_1,
        STG_CLARITY_PATIENT.ADD_LINE_2 AS INPUT_ADDRESS_LINE_2,
        STG_CLARITY_PATIENT.CITY AS INPUT_CITY,
        STG_CLARITY_ZC_STATE.INTERNAL_ID AS STATE_ID,
        STG_CLARITY_PATIENT.ZIP AS INPUT_ZIP_CODE,
        STG_CLARITY_PATIENT.ADD_LINE_1 AS STANDARD_ADDRESS_LINE_1,
        STG_CLARITY_PATIENT.ADD_LINE_2 AS STANDARD_ADDRESS_LINE_2,
        STG_CLARITY_PATIENT.CITY AS STANDARD_CITY,
        STG_CLARITY_ZC_STATE.INTERNAL_ID AS STANDARD_STATE_ID,
        STG_CLARITY_PATIENT.ZIP AS STANDARD_ZIP_CODE,
        NULL AS STANDARD_LATITUDE,
        NULL AS STANDARD_LONGITUDE,
        current_date AS ADDRESS_FROM_DATE,
        TO_DATE('9999-12-31', 'YYYY-MM-DD') AS ADDRESS_TO_DATE,
        'Y' AS IS_VALID_ADDRESS,
        NULL AS ORG_MATCH_CODE,
        NULL AS ORG_LOCATION_CODE,
        NULL AS STANDARD_LOCATION_CODE,
        NULL AS MAILABILITY_SCORE,
        NULL AS IS_ACTIVE,
        NULL AS ORG_LONGITUDE,
        NULL AS ORG_LATITUDE,
        NULL AS CENSUS_BLOCK,
        NULL AS CENSUS_TRACT,
        NULL AS STANDARDIZED_ADDRESS,
        NULL AS CENSUS_BLOCK_GROUP,
        'EPIC' AS DATA_SOURCE_NAME,
        STG_CLARITY_PATIENT.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
        {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    FROM {{ ref('helix_stg_daily_epic_stg_clarity_patient') }} STG_CLARITY_PATIENT
    LEFT JOIN {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_STATE') }} STG_CLARITY_ZC_STATE 
        ON STG_CLARITY_PATIENT.STATE_C = STG_CLARITY_ZC_STATE.STATE_C
    WHERE STG_CLARITY_PATIENT.ADD_LINE_1 IS NULL
)

SELECT
    COALESCE(
        (SELECT MAX(ADDRESS_ID_SK) FROM {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT_ADDRESS')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY PATIENT_ID) AS ADDRESS_ID_SK,
    *
FROM unioned


{% if is_incremental() %}
    WHERE STG_CLARITY_PATIENT.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_PATIENT_ADDRESS.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

{% endsnapshot %}