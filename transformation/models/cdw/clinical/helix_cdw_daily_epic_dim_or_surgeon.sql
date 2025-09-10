
--Model to load incremental data from DIM_OR_SURGEON

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_OR_SURGEON',
    unique_key=['NATIVE_OR_SURGEON_ID', 'DATA_SOURCE_NAME', 'OR_SURGEON_SRVC'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_SER'),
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

WITH CTE AS(
    SELECT 
        DISTINCT CLARITY_SER.PROV_ID, 
        CLARITY_SER.PROV_NAME, 
        CLARITY_SER.PROV_TYPE, 
        CLARITY_SER.PROV_ABBR, 
        CLARITY_SER.USER_ID, 
        CLARITY_SER.EPIC_PROV_ID, 
        CLARITY_SER.CLINICIAN_TITLE, 
        CLARITY_SER.ACTIVE_STATUS, 
        OR_CASE_ALL_SURG.SERVICE_C,
        CLARITY_SER.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
         
    FROM {{ ref('helix_stg_daily_epic_stg_or_case_all_surg') }} OR_CASE_ALL_SURG 
        JOIN {{ ref('helix_stg_daily_epic_stg_clarity_ser') }}  CLARITY_SER 
        ON CLARITY_SER.PROV_ID = OR_CASE_ALL_SURG.SURG_ID
    WHERE OR_CASE_ALL_SURG.OR_CASE_ID IN ( SELECT MAX(OR_CASE_ID) FROM {{ ref('helix_stg_daily_epic_stg_or_case_all_surg') }} GROUP BY SURG_ID )
)

SELECT 
    CTE.PROV_ID AS NATIVE_OR_SURGEON_ID,
    CTE.PROV_ABBR AS OR_SURGEON_MNC,
    CTE.PROV_NAME AS OR_SURGEON_NAME,

    CASE
        WHEN CTE.ACTIVE_STATUS='Active' THEN 'Y'
        WHEN CTE.ACTIVE_STATUS='Inactive' THEN 'N'
        ELSE NULL
    END AS ACTIVE,

    CTE.PROV_TYPE AS OR_SURGEON_TYPE,
    STG_ZC_OR_SERVICE.NAME AS OR_SURGEON_SRVC,

    CASE
        WHEN CTE.USER_ID IS NULL THEN '-1'
        ELSE CTE.USER_ID
    END AS OR_STAFF_ID1,

    NULL AS OR_STAFF_ID2,
    NULL AS OR_STAFF_TYPE_DESC,

    CASE
        WHEN p.PROVIDER_ID='-1'THEN '-1'
        WHEN CTE.PROV_ID IS NULL THEN '-1'
        ELSE CTE.PROV_ID
    END AS PROVIDER_ID,

    COALESCE(
            (SELECT MAX(OR_SURGEON_ID) 
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_OR_SURGEON')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY NATIVE_OR_SURGEON_ID) AS OR_SURGEON_ID,

    CASE 
        WHEN DIM_OR_SERVICE.OR_SERVICE_ID='-1' THEN '-1'
        WHEN CTE.SERVICE_C IS NULL THEN '-1'
        ELSE CTE.SERVICE_C
    END AS OR_SERVICE_ID,

    CASE 
        WHEN CTE.SERVICE_C IS NULL THEN '-1'
        ELSE CTE.SERVICE_C
    END AS NATIVE_OR_SERVICE_ID,

    CTE.PROV_ID AS NATIVE_EPIC_PROVIDER_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

FROM
    CTE
    LEFT JOIN {{ ref('helix_stg_daily_epic_stg_zc_or_service') }} STG_ZC_OR_SERVICE
        ON STG_ZC_OR_SERVICE.SERVICE_C =  CTE.SERVICE_C 

    LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_OR_SERVICE') }}
        ON DIM_OR_SERVICE.OR_SERVICE_ID = CTE.SERVICE_C
    LEFT JOIN ( select native_provider_id, max(provider_id) as provider_id from HELIX_DB_CDW_DEV.CDW_CLINICAL.DIM_EPIC_PROVIDERS group by native_provider_id ) p
        ON p.NATIVE_PROVIDER_ID = CTE.PROV_ID
    
{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_OR_SURGEON.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

