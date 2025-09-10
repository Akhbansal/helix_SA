
--Model to load incremental data from DIM_DEPARTMENT_BEDS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_DEPARTMENT_BEDS',
    unique_key="NATIVE_BED_ID",
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_BED'),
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

WITH CTE AS
(
SELECT 
DISTINCT
STG_CLARITY_DEPARTMENTDIM.DEPARTMENTKEY,  
STG_CLARITY_DEPARTMENTDIM.BEDNAME,
STG_CLARITY_DEPARTMENTDIM.BEDEPICID,
STG_CLARITY_DEPARTMENTDIM.ROOMEPICID,
STG_CLARITY_DEPARTMENTDIM.ROOMNAME,
STG_CLARITY_DEPARTMENTDIM.ROOMGROUPNAME
FROM {{ ref("helix_stg_daily_epic_stg_clarity_departmentdim") }}  STG_CLARITY_DEPARTMENTDIM  
LEFT JOIN  {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT') }} DIM_DEPARTMENT
ON  STG_CLARITY_DEPARTMENTDIM.DEPARTMENTEPICID = DIM_DEPARTMENT.NATIVE_DEPARTMENT_ID
)
        

SELECT 
    CTE.DepartmentKey AS DEPARTMENT_ID ,
    STG_CLARITY_BED.BED_CSN_ID AS NATIVE_BED_ID ,
    CTE.BEDNAME AS BED_NAME ,
    CTE.ROOMEPICID AS NATIVE_ROOM_ID ,
    CTE.ROOMNAME AS ROOM_NAME ,
    CTE.ROOMGROUPNAME AS ROOM_GROUP_NAME ,
    COALESCE(
            (SELECT MAX(BED_ID_SK) 
            FROM {{ this }}), 0
        ) + ROW_NUMBER() OVER (ORDER BY NATIVE_BED_ID) AS BED_ID_SK,
    STG_CLARITY_BED.BED_CONT_DATE_REAL AS BED_CONT_DATE_REAL,
    STG_CLARITY_BED.BED_LABEL AS BED_LABEL,
    STG_CLARITY_BED.RECORD_STATE AS RECORD_STATE,
    STG_CLARITY_BED.CONTACT_DATE AS CONTACT_DATE,
    STG_CLARITY_BED.ROOM_ID AS ROOM_ID,
    STG_CLARITY_BED.TELEPHONE_NUMBER AS TELEPHONE_NUMBER,
    STG_CLARITY_BED.CENSUS_INCLUSN_YN AS CENSUS_INCLUSION_YN,
    STG_CLARITY_BED.BED_STATUS_C AS BED_STATUS_CODE,
    STG_CLARITY_BED.POOL_BED_YN AS POOL_BED_YN,
    STG_CLARITY_BED.END_CONT_DATE_REAL AS END_CONT_DATE_REAL,
    STG_CLARITY_BED.ACCOMMODATION_C AS ACCOMMODATION_CODE,
    STG_CLARITY_BED.SVC_PRIORITY_C AS SERVICE_PRIORITY_CODE,
    STG_CLARITY_BED.DFLT_SVC_PRI_C AS DEFAULT_SERVICE_PRIORITY_CODE,
    STG_CLARITY_BED.ADDL_FLAG_C AS ADDITIONAL_FLAG_CODE,
    STG_CLARITY_BED.EVS_OPT_OUT_YN AS EVS_OPT_OUT_YN,
    STG_CLARITY_BED.PERIOPERATIVE_YN AS PERIOPERATIVE_YN,
    STG_CLARITY_BED.ED_HOLD_YN AS ED_HOLD_YN,
    STG_CLARITY_BED.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    STG_CLARITY_BED.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    STG_CLARITY_BED.ED_HOLD_EX_DTTM AS ED_HOLD_EX_DATETIME,
    STG_CLARITY_BED.ED_HOLD_ARR_MODE_C AS ED_HOLD_ARRIVAL_MODE_CODE,
    STG_CLARITY_BED.ED_HOLD_CREATE_DTTM AS ED_HOLD_CREATE_DATETIME,
    STG_CLARITY_BED.HAAG_INCLUDE_C AS HAAG_INCLUDE_CODE,
    STG_CLARITY_BED.IVR_NAME AS IVR_NAME,
    STG_CLARITY_BED.IS_BUNK_C AS IS_BUNK_CODE,
    STG_CLARITY_BED.LEVEL_OF_CARE_GROUPER_C AS LEVEL_OF_CARE_GROUPER_CODE,
    STG_CLARITY_BED.SERVICE_GROUPER_C AS SERVICE_GROUPER_CODE,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_BED.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_bed") }} STG_CLARITY_BED
    LEFT JOIN CTE 
	ON CTE.BEDEPICID=STG_CLARITY_BED.BED_ID
	

{% if is_incremental() %}
    WHERE STG_CLARITY_BED.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_DEPARTMENT_BEDS.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

