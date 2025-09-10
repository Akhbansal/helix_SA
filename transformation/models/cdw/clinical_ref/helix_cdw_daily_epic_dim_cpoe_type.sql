
--Model to load incremental data from DIM_CPOE_TYPE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_CPOE_TYPE',
    unique_key='NATIVE_CPOE_TYPE_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_EAP'),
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

WITH cte AS (SELECT * FROM  (SELECT proc_id, CODE_TYPE_C, CPT_CODE, CONTACT_DATE, row_number() 
OVER(PARTITION BY proc_id ORDER BY contact_date_real DESC) rn FROM
{{ ref('helix_stg_daily_epic_stg_clarity_eap_ot') }} STG_CLARITY_EAP_OT) a WHERE rn = 1)
, DIM_DEP AS (SELECT * FROM  (SELECT NATIVE_PROCEDURE_ID, PROCEDURE_ID_SK, row_number() 
OVER(PARTITION BY NATIVE_PROCEDURE_ID ORDER BY NATIVE_PROCEDURE_ID DESC) rn FROM
{{source('helix_analytics_de_proj_cdw','DIM_PROCEDURE')}}) a WHERE rn = 1)

        
SELECT 
    COALESCE(
            (SELECT MAX(CPOE_TYPE_ID)
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_CPOE_TYPE')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY STG_CLARITY_EAP.PROC_ID) AS CPOE_TYPE_ID,
    STG_CLARITY_EAP.PROC_CAT_ID AS NATIVE_PROCEDURE_CATEGORY_ID,
    DIM_PROCEDURE_CATEGORY.PROCEDURE_CATEGORY_ID_SK AS PROCEDURE_CATEGORY_ID,
    STG_CLARITY_EAP_OT.CPT_CODE AS CPT4_CODE,
    NULL AS ICD9_CODE,
    STG_CLARITY_EAP.PROC_ID AS NATIVE_CPOE_TYPE_ID,
    STG_CLARITY_EAP_OT.CODE_TYPE_C AS NATIVE_PROCEDURE_CODE_TYPE,
    NULL AS NON_MED_ORDER_SUB_TYPE_ID,
    DIM_NON_MED_ORDER_TYPE.NON_MED_ORDER_TYPE_ID_SK AS NON_MED_ORDER_TYPE_ID,
    DIM_PROCEDURE.PROCEDURE_ID_SK AS PROCEDURE_ID,
    DIM_PROCEDURE_CODE_TYPE.PROCEDURE_CODE_TYPE_ID_SK AS PROCEDURE_CODE_TYPE_ID,
    STG_CLARITY_EAP.PROC_NAME AS CPOE_TYPE_DESCRIPTION,
    STG_CLARITY_EAP.PROC_CODE AS CPOE_TYPE_ABBREVIATION,
    STG_CLARITY_EAP_OT.CODE_TYPE_C AS ORDER_TYPE,
    NULL AS ORDER_SUB_TYPE,
    CONTACT_DATE AS SOURCE_DATE,
    DIM_CPOE_TYPE.B_DISPLAY AS B_DISPLAY,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_EAP.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_EAP') }} STG_CLARITY_EAP
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_PROCEDURE_CATEGORY') }} DIM_PROCEDURE_CATEGORY 
	ON DIM_PROCEDURE_CATEGORY.NATIVE_PROCEDURE_CATEGORY_ID = STG_CLARITY_EAP.PROC_CAT_ID
	LEFT JOIN cte STG_CLARITY_EAP_OT 
	ON STG_CLARITY_EAP.PROC_ID = STG_CLARITY_EAP_OT.PROC_ID
	LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_NON_MED_ORDER_TYPE') }} DIM_NON_MED_ORDER_TYPE 
	ON to_char(STG_CLARITY_EAP_OT.CODE_TYPE_C) = DIM_NON_MED_ORDER_TYPE.NATIVE_NON_MED_ORDER_TYPE_ID
	LEFT JOIN DIM_DEP DIM_PROCEDURE 
	ON STG_CLARITY_EAP.PROC_ID = DIM_PROCEDURE.NATIVE_PROCEDURE_ID
	LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_PROCEDURE_CODE_TYPE') }} DIM_PROCEDURE_CODE_TYPE 
	ON STG_CLARITY_EAP_OT.CODE_TYPE_C = DIM_PROCEDURE_CODE_TYPE.NATIVE_PROCEDURE_CODE_TYPE_ID
	LEFT JOIN {{ this }} DIM_CPOE_TYPE 
	ON DIM_CPOE_TYPE.NATIVE_CPOE_TYPE_ID = STG_CLARITY_EAP.PROC_ID
	
WHERE PROC_NAME IS NOT NULL
{% if is_incremental() %}
    AND STG_CLARITY_EAP.LAST_MODIFIED_DATE > 
    (select COALESCE(max(DIM_CPOE_TYPE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        