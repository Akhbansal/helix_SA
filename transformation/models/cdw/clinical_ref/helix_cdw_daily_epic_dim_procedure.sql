
--Model to load incremental data from DIM_PROCEDURE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_PROCEDURE',
    unique_key='BI_PROCEDURE_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_PROCEDUREDIM'),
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
   COALESCE(
            (SELECT MAX(PROCEDURE_ID_SK)
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_PROCEDURE')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY STG_CLARITY_PROCEDUREDIM.PROCEDURE_KEY) AS PROCEDURE_ID_SK,
    STG_CLARITY_PROCEDUREDIM.Code_Set AS PROCEDURE_CODE_TYPE,
    STG_CLARITY_PROCEDUREDIM.NAME AS PROCEDURE_NAME,
    STG_CLARITY_PROCEDUREDIM.code AS PROCEDURE_CODE,
    STG_CLARITY_PROCEDUREDIM.PROCEDURE_EPIC_ID AS NATIVE_PROCEDURE_ID,--PROCEDURE_KEY
    STG_CLARITY_PROCEDUREDIM.PROCEDURE_KEY AS BI_PROCEDURE_ID,--PROCEDURE_EPIC_ID
    STG_CLARITY_PROCEDUREDIM.Is_Current AS IS_CURRENT,
    STG_CLARITY_PROCEDUREDIM.End_Date AS END_DATE,
    STG_CLARITY_PROCEDUREDIM.Start_Date AS START_DATE,
    STG_CLARITY_PROCEDUREDIM.LEVEL AS PROCEDURE_LEVEL,
    STG_CLARITY_PROCEDUREDIM.OTHER_CODE AS OTHER_CODE,
    STG_CLARITY_PROCEDUREDIM.Other_Code_Type AS OTHER_CODE_TYPE,
    STG_CLARITY_PROCEDUREDIM.Asa_Code AS ASA_CODE,
    STG_CLARITY_PROCEDUREDIM.Ada_Code AS ADA_CODE,
    STG_CLARITY_PROCEDUREDIM.Hcpcs_Code AS HCPCS_CODE,
    STG_CLARITY_PROCEDUREDIM.Cpt_Code AS CPT4_CODE,
    STG_CLARITY_PROCEDUREDIM.Revenue_Code AS REVENUE_CODE,
    COALESCE(PATIENT_FRIENDLY_NAME, 'BLANK') AS PATIENT_FRIENDLY_NAME,
    COALESCE(STG_CLARITY_PROCEDUREDIM.SHORT_NAME, 'BLANK') AS SHORT_NAME,
    COALESCE(DURABLE_KEY, 'BLANK') AS DURABLE_KEY_STRING,
    'DEPRECATED' AS BI_ID_TYPE,
    STG_CLARITY_PROCEDUREDIM.Durable_Key AS DURABLE_KEY,
    STG_CLARITY_EAP.RPT_GRP_NINE AS REPORT_GROUP_NINE_NAME,
    STG_CLARITY_EAP.MAMMO_RELATED_YN AS MAMMO_RELATED_YN,
    STG_CLARITY_EAP_PROD_TRACK.PROD_UNITS AS PRODUCTIVITY_UNIT,
    DIM_PROCEDURE_CATEGORY.PROCEDURE_CATEGORY_ID_SK AS PROCEDURE_CATEGORY_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_PROCEDUREDIM.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    DIM_PROCEDURE_CODE_TYPE.PROCEDURE_CODE_TYPE_ID_SK AS PROCEDURE_CODE_TYPE_ID,
    DIM_CPT4.CPT4_ID_SK as CPT4_ID,
    STG_CLARITY_EAP_OT.CONTACT_DATE_REAL as LAST_CONTACT_DATE_REAL,
    null as CPT_ID,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref('helix_stg_daily_epic_stg_clarity_proceduredim') }} STG_CLARITY_PROCEDUREDIM
    LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_eap') }} STG_CLARITY_EAP 
	ON STG_CLARITY_EAP.PROC_ID = STG_CLARITY_PROCEDUREDIM.PROCEDURE_EPIC_ID 
	LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_eap_prod_track') }} STG_CLARITY_EAP_PROD_TRACK 
	ON STG_CLARITY_EAP.PROC_ID =STG_CLARITY_EAP_PROD_TRACK.PROC_ID AND STG_CLARITY_EAP_PROD_TRACK.LINE = 1
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PROCEDURE_CATEGORY') }} DIM_PROCEDURE_CATEGORY 
	ON STG_CLARITY_PROCEDUREDIM.CATEGORY=DIM_PROCEDURE_CATEGORY.PROCEDURE_CATEGORY_DESCRIPTION
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CPT4') }} DIM_CPT4 
	ON STG_CLARITY_PROCEDUREDIM.Cpt_Code=DIM_CPT4.CPT4_CODE
    LEFT JOIN (Select STG_CLARITY_EAP_OT.PROC_ID as PROC_ID, max(STG_CLARITY_EAP_OT.CONTACT_DATE_REAL) as CONTACT_DATE_REAL
    from {{ ref('helix_stg_daily_epic_stg_clarity_eap_ot') }} STG_CLARITY_EAP_OT group by STG_CLARITY_EAP_OT.PROC_ID) STG_CLARITY_EAP_OT
	ON STG_CLARITY_EAP_OT.PROC_ID = STG_CLARITY_PROCEDUREDIM.PROCEDURE_EPIC_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PROCEDURE_CODE_TYPE') }} DIM_PROCEDURE_CODE_TYPE 
    ON upper(STG_CLARITY_PROCEDUREDIM.Code_Set)=DIM_PROCEDURE_CODE_TYPE.PROCEDURE_CODE_TYPE_CODE

	
WHERE RECORD_STATE_EAP_C  IS NULL
{% if is_incremental() %}
    AND STG_CLARITY_PROCEDUREDIM.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_PROCEDURE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        