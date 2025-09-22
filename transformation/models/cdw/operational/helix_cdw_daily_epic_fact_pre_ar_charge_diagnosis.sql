
--Model to load incremental data from FACT_PRE_AR_CHARGE_DIAGNOSIS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_PRE_AR_CHARGE_DIAGNOSIS',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_FIN_CHG_REVIEW_DX'),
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

SELECT DX.NATIVE_TAR_ID
	,SESS.PRE_AR_SESSION_ID
	,DX.LINE
	,DX.NATIVE_DX_ID
	,DIAG.DIAGNOSIS_ID_SK
	,DX.NATIVE_SERV_AREA_ID
	,SERV_AREA.SERVICE_AREA_ID_SK
	,DX.DX_QUALIFIER_CODE
	,DX.DX_QUALIFIER_NAME
    ,DX.LAST_MODIFIED_DATE
FROM {{source ('helix_analytics_de_proj_stg','STG_FIN_CHG_REVIEW_DX')}} DX
LEFT JOIN {{source("helix_analytics_de_proj_cdw","FACT_PRE_AR_SESSION")}} SESS ON CAST(DX.NATIVE_TAR_ID AS VARCHAR(50)) = CAST(SESS.NATIVE_TAR_ID AS VARCHAR(50))
LEFT JOIN {{source ("helix_analytics_de_proj_cdw","DIM_DIAGNOSIS")}} DIAG ON CAST(DX.NATIVE_DX_ID AS VARCHAR(50)) = CAST(DIAG.NATIVE_DIAGNOSIS_ID AS VARCHAR(50))
LEFT JOIN {{(source("helix_analytics_de_proj_cdw","DIM_SERVICE_AREA"))}} SERV_AREA ON CAST(DX.NATIVE_SERV_AREA_ID AS VARCHAR(50)) = CAST(SERV_AREA.NATIVE_SERVICE_AREA_ID AS VARCHAR(50))
),

FINAL AS(
SELECT 

COALESCE(
            (SELECT MAX(PRE_AR_CHARGE_DIAGNOSIS_ID)
            FROM {{ source('helix_analytics_de_proj_cdw','FACT_PRE_AR_CHARGE_DIAGNOSIS')}}), 1
    ) + ROW_NUMBER() OVER (ORDER BY NATIVE_TAR_ID) AS PRE_AR_CHARGE_DIAGNOSIS_ID,
CTE.NATIVE_TAR_ID AS NATIVE_TAR_ID,
CTE.PRE_AR_SESSION_ID AS PRE_AR_SESSION_ID,
CTE.LINE AS LINE,
CTE.DIAGNOSIS_ID_SK AS DIAGNOSIS_ID,
CTE.SERVICE_AREA_ID_SK AS SERVICE_AREA_ID,
CTE.DX_QUALIFIER_CODE AS DX_QUALIFIER_CODE,
CTE.DX_QUALIFIER_NAME AS DX_QUALIFIER_DESCRIPTION,
CTE.LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM CTE)

SELECT * FROM FINAL FINAL_CTE

{% if is_incremental() %}
    WHERE FINAL_CTE.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_PRE_AR_CHARGE_DIAGNOSIS.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        