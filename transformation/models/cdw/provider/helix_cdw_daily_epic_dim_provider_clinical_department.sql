
--Model to load incremental data from DIM_PROVIDER_CLINICAL_DEPARTMENT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_PROVIDER_CLINICAL_DEPARTMENT',
    unique_key='PROVIDER_CLINICAL_DEPT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw', 'DIM_DEPARTMENT'),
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



WITH CTE1 AS (
SELECT DISTINCT
        a.ServiceAreaName AS SERVICE_AREA_NAME,
        TO_VARCHAR(TO_NUMBER(c.dr_id)) AS DR_ID,
        c.FACILITY_ID  as native_facility_id,
        c.staff_cd as STAFF_CD,
        a.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE
    FROM {{ ref("helix_stg_daily_epic_stg_clarity_departmentdim") }}  a
    JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ECHO_CLINICAL_PROVIDER') }} c
        ON
            CASE
                WHEN c.FACILITY_ID = 'BURK' THEN '53'
                WHEN c.FACILITY_ID = 'MVH' THEN '20'
                WHEN c.FACILITY_ID = 'SSMC' THEN '30'
                WHEN c.FACILITY_ID = 'HOSP' THEN '10'
                ELSE NULL
            END = a.ServiceAreaEpicId
    WHERE a.IsServiceArea = 1--'Y' todo to be updated 
      AND NULLIF(LENGTH(TRIM(TRANSLATE(dr_id, ' +-.0123456789', ' '))), 0) IS NULL
)
, CTE2 as(
SELECT
DISTINCT A.PROV_ID as PROV_ID, B.IDENTITY_ID as IDENTITY_ID
FROM
{{ ref("helix_stg_daily_epic_stg_clarity_ser") }}  A
JOIN {{ ref("helix_stg_daily_epic_stg_clarity_identity_ser_id") }} B
ON A.PROV_ID = B.PROV_ID
WHERE B.IDENTITY_TYPE_ID = 139
)


SELECT 
    DIM_EPIC_PROVIDERS.PROVIDER_ID AS PROVIDER_ID,
    -- (SELECT CASE WHEN MAX(PROVIDER_CLINICAL_DEPT_ID)=NULL THEN 1 ELSE MAX(PROVIDER_CLINICAL_DEPT_ID)+1 END AS PROVIDER_CLINICAL_DEPT_ID FROM {{this}}) AS PROVIDER_CLINICAL_DEPT_ID,
    COALESCE(
            (SELECT MAX(PROVIDER_CLINICAL_DEPT_ID) 
            FROM {{ this }}), 0
        ) + ROW_NUMBER() OVER (ORDER BY PROVIDER_ID) AS PROVIDER_CLINICAL_DEPT_ID,

    
    COALESCE(TRIM(CTE1.SERVICE_AREA_NAME), 'BLANK') AS CLINICAL_SERVICE_AREA_DESC,
    COALESCE(TRIM(DIM_ECHO_CLINICAL_PROVIDER.DEPARTMENT_NAME), 'BLANK') AS CLINICAL_DEPARTMENT_DESC,
    COALESCE(TRIM(DIM_ECHO_CLINICAL_PROVIDER.SECTION_NAME), 'BLANK') AS CLINICAL_DIVISION_DESC,
    CTE1.STAFF_CD AS STAFF_CD,
    CTE1.NATIVE_FACILITY_ID AS NATIVE_FACILITY_ID,
    CASE 
        WHEN CTE1.NATIVE_FACILITY_ID = 'HOSP' AND CTE1.STAFF_CD NOT IN ('D','COU','EMN','EM') THEN 1
        ELSE 0
    END AS OPPE_ELIGIBLE_YN,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE1.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE1
    LEFT JOIN CTE2
    ON CTE1.DR_ID = CTE2.IDENTITY_ID
    LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_EPIC_PROVIDERS") }} DIM_EPIC_PROVIDERS 
    ON cast(DIM_EPIC_PROVIDERS.PROVIDER_ID as varchar)=CTE2.PROV_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ECHO_CLINICAL_PROVIDER') }} DIM_ECHO_CLINICAL_PROVIDER     
	ON COALESCE(TRIM(CTE2.IDENTITY_ID), 'BLANK') = DIM_ECHO_CLINICAL_PROVIDER.DR_ID
    AND 
        CASE 
            WHEN CTE1.SERVICE_AREA_NAME = 'MMC SERVICE AREA' THEN 'MONTEFIORE MEDICAL CENTER'
            WHEN CTE1.SERVICE_AREA_NAME = 'MT VERNON SERVICE AREA' THEN 'MONTEFIORE MOUNT VERNON'
            WHEN CTE1.SERVICE_AREA_NAME = 'NEW ROCHELLE SERVICE AREA' THEN 'MONTEFIORE NEW ROCHELLE'
            WHEN CTE1.SERVICE_AREA_NAME = 'BURKE SERVICE AREA' THEN 'BURKE REHABILITATION HOSPITAL'
            ELSE CTE1.SERVICE_AREA_NAME
        END = DIM_ECHO_CLINICAL_PROVIDER.FACILITY_NAME

{% if is_incremental() %}
    WHERE CTE1.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_PROVIDER_CLINICAL_DEPARTMENT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        