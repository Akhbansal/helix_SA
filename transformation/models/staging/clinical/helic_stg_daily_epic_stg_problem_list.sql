
--Model to load incremental data from STG_PROBLEM_LIST

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PROBLEM_LIST',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
		"{{update_pre_data_load_task_run_stats(
			source('helix_analytics_de_proj_raw', 'RAW_PROBLEM_LIST'),
			this,
			var('batch_name'),
			model.original_file_path,
			''
		)}}","{{ set_query_tagging() }}", "TRUNCATE TABLE IF EXISTS {{ this }}"],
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

WITH LIST_ID AS (
SELECT PROBLEM_LIST_ID
FROM {{ source ('helix_analytics_de_proj_raw','RAW_PROBLEM_LIST')}}
WHERE DATE_OF_ENTRY BETWEEN DATE_TRUNC('YEAR', CURRENT_DATE) AND DATE_TRUNC('YEAR', CURRENT_DATE)
UNION
SELECT DISTINCT HX.PROBLEM_LIST_ID FROM 
{{ source ('helix_analytics_de_proj_stg','STG_CLARITY_PAT_ENC')}} PENC JOIN {{ source ('helix_analytics_de_proj_raw','RAW_PROBLEM_LIST_HX')}} HX ON HX.HX_PROBLEM_EPT_CSN=PENC.PAT_ENC_CSN_ID
WHERE CONTACT_DATE BETWEEN DATE_TRUNC('YEAR', CURRENT_DATE) AND DATE_TRUNC('YEAR', CURRENT_DATE)
)

SELECT DISTINCT
TO_CHAR(PL.PROBLEM_LIST_ID)  AS PROBLEM_LIST_ID
,PAT.PAT_MRN_ID AS PAT_MRN_ID
,PL.DX_ID AS DX_ID
,PL.CLASS_OF_PROBLEM_C AS CLASS_OF_PROBLEM_C
,PL.PROBLEM_STATUS_C AS PROBLEM_STATUS_C
,PL.DATE_OF_ENTRY AS DATE_OF_ENTRY
,PL.RESOLVED_DATE AS RESOLVED_DATE
,PL.UPDATE_DATE AS UPDATE_DATE
,PENC.VISIT_PROV_ID AS VISIT_PROV_ID 
,EMP.PROV_ID AS PROV_ID
,PL.NOTED_DATE AS NOTED_DATE
,PL.PAT_ID AS PAT_ID
,TRIM(PL.PROBLEM_CMT) as PROBLEM_CMT
,HX.HX_PROBLEM_EPT_CSN as PROBLEM_EPT_CSN
,DEP.SERV_AREA_ID 
,PENC.DEPARTMENT_ID
,DX.CURRENT_ICD9_LIST
,DX.CURRENT_ICD10_LIST
,{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM {{ source ('helix_analytics_de_proj_raw','RAW_PROBLEM_LIST')}} PL 
JOIN LIST_ID ON PL.PROBLEM_LIST_ID = LIST_ID.PROBLEM_LIST_ID
JOIN {{ source ('helix_analytics_de_proj_raw','RAW_PATIENT')}} PAT ON PL.PAT_ID=PAT.PAT_ID
JOIN {{ source ('helix_analytics_de_proj_raw','RAW_PROBLEM_LIST_HX')}} HX ON PL.PROBLEM_LIST_ID=HX.PROBLEM_LIST_ID 
LEFT OUTER JOIN {{ source ('helix_analytics_de_proj_raw','RAW_CLARITY_EMP')}}  EMP ON PL.ENTRY_USER_ID=EMP.USER_ID
JOIN  {{ source ('helix_analytics_de_proj_raw','RAW_CLARITY_EDG')}} DX ON PL.DX_ID = DX.DX_ID
JOIN {{ source ('helix_analytics_de_proj_raw','RAW_PAT_ENC')}} PENC ON HX.HX_PROBLEM_EPT_CSN=PENC.PAT_ENC_CSN_ID
LEFT JOIN  {{ source ('helix_analytics_de_proj_raw','RAW_CLARITY_DEP')}}  DEP ON PENC.DEPARTMENT_ID = DEP.DEPARTMENT_ID
WHERE HX.LINE = 1
{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	
