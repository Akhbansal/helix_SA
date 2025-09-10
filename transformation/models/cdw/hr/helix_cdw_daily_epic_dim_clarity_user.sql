
--Model to load incremental data from DIM_CLARITY_USER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_CLARITY_USER',
    unique_key=['NATIVE_USER_ID','LINE','HB_PB_FLAG'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_EMP_AR_SA'),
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

WITH CTE AS (
    SELECT s.USER_ID,  s.SERV_AREA_ID, s.LINE, s.DFLT_SEC_CLASS_C,  NULL AS HB_SA_USER_CLASS_ID, PB_FAC_C as NATIVE_FAC_ID, 'PB' AS HB_PB_FLAG, s.LAST_MODIFIED_DATE
    FROM
    {{ ref('helix_stg_daily_epic_stg_clarity_emp_ar_sa') }}  s
    union
    SELECT
    s.USER_ID, s.HB_SERVICE_AREA_ID, s.LINE,  NULL AS DFLT_SEC_CLASS_C, s.HB_SA_USER_CLASS_ID, s.HB_FAC_C as NATIVE_FAC_ID , 'HB' AS HB_PB_FLAG, s.LAST_MODIFIED_DATE
    FROM
    {{ ref('helix_stg_daily_epic_stg_clarity_emp_hb_sa') }} s 
)
        
SELECT 
    COALESCE(
                (SELECT MAX(USER_ID_SK)
                FROM {{ source('helix_analytics_de_proj_cdw','DIM_CLARITY_USER')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY CTE.USER_ID,CTE.LINE,CTE.HB_PB_FLAG) AS USER_ID_SK,
    upper(CTE.USER_ID) AS NATIVE_USER_ID,
    CTE.SERV_AREA_ID AS NATIVE_SERVICE_AREA_ID,
    DIM_USER.USER_FULL_NAME AS USER_FULL_NAME,
    DIM_USER.PROVIDER_ID AS PROVIDER_ID,
    DIM_USER.SYSTEM_LOGIN AS SYSTEM_LOGIN,
    DIM_USER.SECURITY_CLASS_ID AS SECURITY_CLASS_ID,
    CTE.LINE AS LINE,
    DIM_SERVICE_AREA.NATIVE_SERVICE_AREA_ID AS SERVICE_AREA_ID, --?
    CTE.NATIVE_FAC_ID AS NATIVE_FACILITY_ID,
    CTE.HB_SA_USER_CLASS_ID AS HB_NATIVE_SA_USER_CLASS_ID,
    CTE.DFLT_SEC_CLASS_C AS DEFAULT_SEC_CLASS_ID,
    CTE.HB_PB_FLAG AS HB_PB_FLAG,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_USER') }} DIM_USER 
	ON DIM_USER.NATIVE_USER_ID = CTE.USER_ID
	LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_SERVICE_AREA') }} DIM_SERVICE_AREA 
	ON CTE.SERV_AREA_ID = DIM_SERVICE_AREA.NATIVE_SERVICE_AREA_ID
	

{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_CLARITY_USER.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        