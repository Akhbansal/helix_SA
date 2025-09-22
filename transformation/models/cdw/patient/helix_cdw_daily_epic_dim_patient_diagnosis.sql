
--Model to load incremental data from DIM_PATIENT_DIAGNOSIS

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_PATIENT_DIAGNOSIS',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_PROBLEM_LIST'),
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



WITH max_id_cte AS (
    SELECT COALESCE(MAX(PATIENT_PROBLEM_ID_SK), 1) AS max_id
    FROM {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT_DIAGNOSIS')}}
)
SELECT 
   max_id_cte.max_id + ROW_NUMBER() OVER (ORDER BY STG_PROBLEM_LIST.PROBLEM_LIST_ID) AS PATIENT_PROBLEM_ID_SK,
    DIM_DIAGNOSIS_EDG.DIAGNOSIS_ID_SK AS DIAGNOSIS_ID,
    STG_MERGEMRN.NEWPATIENTID AS PATIENT_ID,
    NULL AS DIAGNOSIS_DISPOSITION_ID,
    CASE When STG_PROBLEM_LIST.PROBLEM_STATUS_C=1 Then 1
When STG_PROBLEM_LIST.PROBLEM_STATUS_C=2 then 2
When STG_PROBLEM_LIST.PROBLEM_STATUS_C=3 then 6 END AS DIAGNOSIS_STATUS_ID,
    STG_PROBLEM_LIST.DATE_OF_ENTRY AS DIAGNOSIS_START_DATE,
    STG_PROBLEM_LIST.RESOLVED_DATE AS DIAGNOSIS_END_DATE,
    NULL AS AUTO_RESOLVE_DATE,
    DIM_PROVIDER.PROVIDER_ID_SK AS RECORDING_PROVIDER_ID,
    DIM_PROVIDER.PROVIDER_ID_SK AS LAST_UPDATE_PROVIDER_ID,
    STG_PROBLEM_LIST.PROBLEM_CMT AS DIAGNOSIS_COMMENT,
    DIM_FACILITY_CAREUNIT.CARE_UNIT_ID AS FACILITY_ID,
    STG_PROBLEM_LIST.PROBLEM_LIST_ID AS NATIVE_PROBLEM_LIST_ID,
    NULL AS NATIVE_PROBLEM_DISPOSITION_ID,
    NULL AS NATIVE_PROBLEM_STATUS_ID,
    NULL AS  NATIVE_PATIENT_ID,
    NULL AS  NATIVE_ENCOUNTER_ID,
    DIM_SERVICE_AREA.SERVICE_AREA_ID_SK AS SERVICE_AREA_ID,
    STG_PROBLEM_LIST.NOTED_DATE AS ONSET_DATE,
    DIM_SERVICE_AREA.NATIVE_SERVICE_AREA_ID AS NATIVE_SERVICE_AREA_ID,
    DIM_PROVIDER.PROVIDER_ID_SK AS CREATED_BY_PCP_ID,
    STG_PROBLEM_LIST.DATE_OF_ENTRY AS SOURCE_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM {{ source('helix_analytics_de_proj_stg', 'STG_CLARITY_PROBLEM_LIST') }} STG_PROBLEM_LIST
LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_DIAGNOSIS') }} DIM_DIAGNOSIS_EDG
    ON DIM_DIAGNOSIS_EDG.DIAGNOSIS_ID_SK = STG_PROBLEM_LIST.DX_ID
LEFT JOIN {{ source('helix_analytics_de_proj_stg', 'STG_MERGEMRN') }} STG_MERGEMRN
    ON TO_VARCHAR(STG_MERGEMRN.MERGEMRNID) = TO_VARCHAR(STG_PROBLEM_LIST.PAT_ID)
LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_PROVIDER') }} DIM_PROVIDER
    ON TO_VARCHAR(DIM_PROVIDER.NATIVE_PROVIDER_ID) = TO_VARCHAR(STG_PROBLEM_LIST.PROBLEM_LIST_ID) 
LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_FACILITY_CAREUNIT') }} DIM_FACILITY_CAREUNIT
    ON TO_VARCHAR(DIM_FACILITY_CAREUNIT.NATIVE_DEPARTMENT_ID) = TO_VARCHAR(DIM_PROVIDER.PROVIDER_DEPARTMENT_ID)
LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_SERVICE_AREA') }} DIM_SERVICE_AREA
    ON DIM_SERVICE_AREA.NATIVE_SERVICE_AREA_ID = DIM_FACILITY_CAREUNIT.NATIVE_SERVICE_AREA_ID
CROSS JOIN max_id_cte


{% if is_incremental() %}
    WHERE STG_CLARITY_PROBLEM_LIST.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_PATIENT_DIAGNOSIS.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        