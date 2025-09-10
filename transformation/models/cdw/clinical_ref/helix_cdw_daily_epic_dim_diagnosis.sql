
--Model to load incremental data from DIM_DIAGNOSIS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_DIAGNOSIS',
    unique_key='NATIVE_DIAGNOSIS_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_EDG'),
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
    CAST((SELECT MAX(DIAGNOSIS_ID_SK)
          FROM {{ source('helix_analytics_de_proj_cdw','DIM_DIAGNOSIS')}}) AS NUMBER),
    0) + ROW_NUMBER() OVER (ORDER BY STG_CLARITY_EDG.DX_ID) AS DIAGNOSIS_ID_SK,
    COALESCE(STG_CLARITY_EDG.CURRENT_ICD10_LIST,'BLANK') AS ICD10_CODE_LIST,
    COALESCE(STG_CLARITY_EDG.CURRENT_ICD9_LIST,'BLANK') AS ICD9_CODE_LIST,
    STG_CLARITY_EDG.DX_NAME AS DIAGNOSIS_DESCRIPTION,
    STG_CLARITY_EDG.DX_GROUP AS DIAGNOSIS_GROUP,
    COALESCE(STG_CLARITY_EDG.REF_BILL_CODE,'BLANK') as ICD_CODE,
    COALESCE(STG_CLARITY_ZC_EDG_CODE_SET.NAME,'BLANK') AS ICD_VERSION,
    CAST(STG_CLARITY_EDG.DX_ID as Varchar) AS NATIVE_DIAGNOSIS_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_EDG.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}  
FROM
    {{ source("helix_analytics_de_proj_stg", "STG_CLARITY_EDG") }} STG_CLARITY_EDG
    LEFT JOIN {{ source("helix_analytics_de_proj_stg", "STG_CLARITY_ZC_EDG_CODE_SET") }} STG_CLARITY_ZC_EDG_CODE_SET 
	ON STG_CLARITY_EDG.ref_bill_code_set_c = STG_CLARITY_ZC_EDG_CODE_SET.edg_code_set_c
	

{% if is_incremental() %}
    WHERE STG_CLARITY_EDG.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}

        