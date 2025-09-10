
--Model to load incremental data from STG_INPATIENT_CENSUS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_INPATIENT_CENSUS',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_INPATIENT_CENSUS'),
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
RAW_INPATIENT_CENSUS.ACCOMMODATIONTYPEID AS ACCOMMODATION_TYPE_ID,
RAW_INPATIENT_CENSUS.ATTENDINGPROVIDERID AS ATTENDING_PROVIDER_ID,
RAW_INPATIENT_CENSUS.BEDID AS BED_ID,
RAW_INPATIENT_CENSUS.ISOVERFLOW AS IS_OVERFLOW,
RAW_INPATIENT_CENSUS.CENSUSDATETIME AS CENSUS_DATETIME,
RAW_INPATIENT_CENSUS.CENSUSPOINTDESC AS CENSUS_POINT_DESCRIPTION,
RAW_INPATIENT_CENSUS.CENSUSPOINTID AS CENSUS_POINT_ID,
RAW_INPATIENT_CENSUS.COUNT AS CENSUS_COUNT,
RAW_INPATIENT_CENSUS.DEPARTMENT_ID AS DEPARTMENT_ID,
RAW_INPATIENT_CENSUS.ICUID AS ICU_ID,
RAW_INPATIENT_CENSUS.INPATIENTCENSUSID AS INPATIENT_CENSUS_ID,
RAW_INPATIENT_CENSUS.NATIVENURSINGSTATIONID AS NATIVE_NURSING_STATION_ID,
RAW_INPATIENT_CENSUS.NATIVEROOMID AS NATIVE_ROOM_ID,
RAW_INPATIENT_CENSUS.NURSINGSTATIONID AS NURSING_STATION_ID,
RAW_INPATIENT_CENSUS.ROOMID AS ROOM_ID,
RAW_INPATIENT_CENSUS.SERVICEID AS SERVICE_ID,
RAW_INPATIENT_CENSUS.TRANSFERID AS TRANSFER_ID,
RAW_INPATIENT_CENSUS.TRANSFERINDATETIME AS TRANSFER_IN_DATETIME,
RAW_INPATIENT_CENSUS.TRANSFERTYPEID AS TRANSFER_TYPE_ID,
RAW_INPATIENT_CENSUS.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_INPATIENT_CENSUS") }} RAW_INPATIENT_CENSUS
    

{% if is_incremental() %}
    WHERE RAW_INPATIENT_CENSUS.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
         AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
