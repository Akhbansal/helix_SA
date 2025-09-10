
--Model to load incremental data from STG_CLARITY_IDENTITY_SER_ID

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_IDENTITY_SER_ID',
    unique_key="IDENTITY_ID",
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_IDENTITY_SER_ID'),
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
    RAW_CLARITY_IDENTITY_SER_ID.PROV_ID AS PROV_ID,
    RAW_CLARITY_IDENTITY_SER_ID.LINE AS LINE,
    RAW_CLARITY_IDENTITY_SER_ID.IDENTITY_ID AS IDENTITY_ID,
    RAW_CLARITY_IDENTITY_SER_ID.IDENTITY_TYPE_ID AS IDENTITY_TYPE_ID,
    RAW_CLARITY_IDENTITY_SER_ID.CM_PHY_OWNER_ID AS CM_PHY_OWNER_ID,
    RAW_CLARITY_IDENTITY_SER_ID.CM_LOG_OWNER_ID AS CM_LOG_OWNER_ID,
    RAW_CLARITY_IDENTITY_SER_ID.MPI_ID_FROM_DATE AS MPI_ID_FROM_DATE,
    RAW_CLARITY_IDENTITY_SER_ID.MPI_ID_TO_DATE AS MPI_ID_TO_DATE,
    RAW_CLARITY_IDENTITY_SER_ID.MPI_RET_CHK_PP_ID AS MPI_RET_CHK_PP_ID,
    RAW_CLARITY_IDENTITY_SER_ID.MPI_RET_CHK_RULE_ID AS MPI_RET_CHK_RULE_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_IDENTITY_SER_ID.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_IDENTITY_SER_ID") }} RAW_CLARITY_IDENTITY_SER_ID
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_IDENTITY_SER_ID.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_IDENTITY_SER_ID.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        