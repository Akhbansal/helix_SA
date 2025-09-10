
--Model to load incremental data from FACT_INPATIENT_CENSUS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_INPATIENT_CENSUS',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        ref('helix_stg_daily_epic_stg_inpatient_census'),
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
STG_INPATIENT_CENSUS.ACCOMMODATION_TYPE_ID,
STG_INPATIENT_CENSUS.ATTENDING_PROVIDER_ID,
STG_INPATIENT_CENSUS.BED_ID,
STG_INPATIENT_CENSUS.IS_OVERFLOW,
STG_INPATIENT_CENSUS.CENSUS_DATETIME,
STG_INPATIENT_CENSUS.CENSUS_POINT_DESCRIPTION,
STG_INPATIENT_CENSUS.CENSUS_POINT_ID,
STG_INPATIENT_CENSUS.CENSUS_COUNT,
STG_INPATIENT_CENSUS.DEPARTMENT_ID,
STG_INPATIENT_CENSUS.ICU_ID,
STG_INPATIENT_CENSUS.INPATIENT_CENSUS_ID,
STG_INPATIENT_CENSUS.NATIVE_NURSING_STATION_ID,
STG_INPATIENT_CENSUS.NATIVE_ROOM_ID,
STG_INPATIENT_CENSUS.NURSING_STATION_ID,
STG_INPATIENT_CENSUS.ROOM_ID,
STG_INPATIENT_CENSUS.SERVICE_ID,
STG_INPATIENT_CENSUS.TRANSFER_ID,
STG_INPATIENT_CENSUS.TRANSFER_IN_DATETIME AS TRANSFER_IN_DATETIME,
STG_INPATIENT_CENSUS.TRANSFER_TYPE_ID AS TRANSFER_TYPE_ID,
STG_INPATIENT_CENSUS.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref('helix_stg_daily_epic_stg_inpatient_census') }} STG_INPATIENT_CENSUS
    

{% if is_incremental() %}
    WHERE STG_INPATIENT_CENSUS.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
         AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
