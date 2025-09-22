
--Model to load incremental data from STG_ALLERGY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_ALLERGY',
    unique_key='ALLERGY_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_ALLERGY'),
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
    ALLERGY_ID  AS ALLERGY_ID ,
    SEVERITY_C  AS SEVERITY_C ,
    UPDATE_DATE  AS UPDATE_DATE ,
    CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    ALLERGY_SEVERITY_C  AS ALLERGY_SEVERITY_C ,
    ALRGY_STATUS_C  AS ALRGY_STATUS_C ,
    ALRGY_DLET_RSN_C  AS ALRGY_DLET_RSN_C ,
    ALRGY_DLT_CMT AS ALRGY_DLT_CMT,
    CONTRA_EXP_DT  AS CONTRA_EXP_DT ,
    ALRGY_ENTERED_DTTM  AS ALRGY_ENTERED_DTTM ,
    PAT_ID AS PAT_ID,
    ALLERGY_SYNONYM AS ALLERGY_SYNONYM,
    REC_ARCHIVED_YN AS REC_ARCHIVED_YN,
    ALLERGY_CERTAINTY_C  AS ALLERGY_CERTAINTY_C ,
    ALLERGY_SOURCE_C  AS ALLERGY_SOURCE_C ,
    ALLERGY_PAT_CSN  AS ALLERGY_PAT_CSN ,
    ALRGY_EST_START_DATE_VAL AS ALRGY_EST_START_DATE_VAL,
    ALLERGY_NOTED_DATE_ACCURACY_C  AS ALLERGY_NOTED_DATE_ACCURACY_C ,
    LAST_MODIFIED_DATE  AS LAST_MODIFIED_DATE ,
    ALLERGEN_ID  AS ALLERGEN_ID ,
    DESCRIPTION AS DESCRIPTION,
    REACTION AS REACTION,
    DATE_NOTED  AS DATE_NOTED ,
    STATUS AS STATUS,
    ENTERED_DATE  AS ENTERED_DATE ,
    ENTRY_USER_ID AS ENTRY_USER_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_ALLERGY") }} RAW_ALLERGY
    

{% if is_incremental() %}
    WHERE LAST_MODIFIED_DATE > (select COALESCE(max(STG_ALLERGY.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        