
--Model to load incremental data from STG_FIN_CHG_REVIEW_DX

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_FIN_CHG_REVIEW_DX',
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
SELECT CLR_DX.TAR_ID, 
CLR_DX.LINE, CLR_DX.DX_ID, CLR_DX.SERV_AREA_ID, 
CLR_DX.DX_QUAL_C, 
DX_QL.NAME AS DX_QUALIFIER_NAME,
CLR_DX.LAST_MODIFIED_DATE
FROM {{ source('helix_analytics_de_proj_raw', 'RAW_CHG_REVIEW_DX')}} CLR_DX
LEFT JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_ZC_DX_QUALIFIER')}} DX_QL 
ON CLR_DX.DX_QUAL_C=DX_QL.DX_QUALIFIER_C
),

FINAL AS(
SELECT 

COALESCE(
            (SELECT MAX(CHG_REVIEW_DX_ID)
            FROM {{ source('helix_analytics_de_proj_stg', 'STG_FIN_CHG_REVIEW_DX')}}), 1
    ) + ROW_NUMBER() OVER (ORDER BY TAR_ID) AS CHG_REVIEW_DX_ID,
CTE.TAR_ID AS NATIVE_TAR_ID,
CTE.LINE AS LINE,
CTE.DX_ID AS NATIVE_DX_ID,
CTE.SERV_AREA_ID AS NATIVE_SERV_AREA_ID,
CTE.DX_QUAL_C AS DX_QUALIFIER_CODE,
CTE.DX_QUALIFIER_NAME AS DX_QUALIFIER_NAME,
CTE.LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM CTE)


SELECT * FROM FINAL FINAL_CTE

{% if is_incremental() %}
WHERE FINAL_CTE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_FIN_CHG_REVIEW_DX.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}

        