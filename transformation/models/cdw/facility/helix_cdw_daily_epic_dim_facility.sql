
--Model to load incremental data from DIM_FACILITY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_FACILITY',
    unique_key='NATIVE_FACILITY_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_FACILITY'),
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

    '4' AS FACILITY_GROUPER_ID,
    STG_CLARITY_FACILITY.LOC_NAME AS FACILITY_NAME,
    NULL AS FACILITY_ADDRESS,
    STG_CLARITY_FACILITY.LOCATION_ABBR AS FACILITY_ABBREVIATION,
    STG_CLARITY_FACILITY.GL_PREFIX AS FACILITY_GL_PREFIX,
    'EPIC' AS PRIMARY_SOURCE,
    STG_CLARITY_FACILITY.LOC_ID AS NATIVE_FACILITY_ID,
    COALESCE(
            (SELECT MAX(FACILITY_ID_SK)
            FROM {{ this }}), 0
    ) + ROW_NUMBER() OVER (ORDER BY STG_CLARITY_FACILITY.LOC_ID) AS FACILITY_ID_SK,

    DIM_SERVICE_AREA.SERVICE_AREA_ID_SK AS SERVICE_AREA_ID,
    STG_CLARITY_FACILITY.SERV_AREA_ID AS NATIVE_SERVICE_AREA_ID,
    DIM_FACILITY.FACILITY_ID_SK AS PARENT_LOCATION_ID,
    TO_CHAR(TO_NUMBER(ADT_PARENT_ID)) AS NATIVE_PARENT_LOCATION_ID,
    DIM_PLACE_OF_SERVICE.PLACE_OF_SERVICE_TYPE_ID_SK AS PLACE_OF_SERVICE_TYPE_ID,
    STG_CLARITY_FACILITY.POS_TYPE_C AS NATIVE_PLACE_OF_SERVICE_TYPE_ID,
    STG_CLARITY_FACILITY.NAME AS RECORD_STATUS,
    STG_CLARITY_FACILITY.POS_CODE AS PLACE_OF_SERVICE_CODE,
    DIM_ADMIT_LOCATION_TYPE.ADT_LOCATION_TYPE_ID_SK AS ADT_LOCATION_TYPE_ID,
    STG_CLARITY_FACILITY.ADT_LOCATION_TYPE_C AS NATIVE_ADT_LOCATION_TYPE_ID,
    DIM_FACILITY.FACILITY_ID_SK AS HOSPITAL_PARENT_LOCATION_ID,
    STG_CLARITY_FACILITY.HOSP_PARENT_LOC_ID AS NATIVE_HOSPITAL_PARENT_LOCATION_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_FACILITY.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_facility") }} STG_CLARITY_FACILITY
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_SERVICE_AREA') }} DIM_SERVICE_AREA 
	ON STG_CLARITY_FACILITY.SERV_AREA_ID=DIM_SERVICE_AREA.NATIVE_SERVICE_AREA_ID AND DIM_SERVICE_AREA.DATA_SOURCE_NAME='EPIC'
	LEFT JOIN {{ this }} DIM_FACILITY 
	ON STG_CLARITY_FACILITY.ADT_PARENT_ID=DIM_FACILITY.NATIVE_FACILITY_ID
	LEFT JOIN {{ this }} DIM_FACILITY_1
	ON STG_CLARITY_FACILITY.HOSP_PARENT_LOC_ID=DIM_FACILITY_1.NATIVE_FACILITY_ID
	LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PLACE_OF_SERVICE') }} DIM_PLACE_OF_SERVICE 
	ON STG_CLARITY_FACILITY.POS_TYPE_C = DIM_PLACE_OF_SERVICE.NATIVE_PLACE_OF_SERVICE_TYPE_ID AND DIM_PLACE_OF_SERVICE.DATA_SOURCE_NAME='EPIC'
	LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ADMIT_LOCATION_TYPE') }} DIM_ADMIT_LOCATION_TYPE 
	ON DIM_ADMIT_LOCATION_TYPE.NATIVE_ADT_LOCATION_TYPE_ID=STG_CLARITY_FACILITY.ADT_LOCATION_TYPE_C AND DIM_ADMIT_LOCATION_TYPE.SOURCE_SYSTEM = 'EPIC'


{% if is_incremental() %}
    WHERE STG_CLARITY_FACILITY.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_FACILITY.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        