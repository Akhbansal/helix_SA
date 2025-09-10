
--Model to load incremental data from STG_HSP_ATND_PROV

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_HSP_ATND_PROV',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_bkp', 'RAW_HSP_ATND_PROV'),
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
    RAW_HSP_ATND_PROV.PAT_ID AS PAT_ID,
    RAW_HSP_ATND_PROV.PAT_ENC_DATE_REAL AS PAT_ENC_DATE_REAL,
    RAW_HSP_ATND_PROV.LINE AS LINE,
    RAW_HSP_ATND_PROV.ATTEND_FROM_DATE AS ATTEND_FROM_DATE,
    RAW_HSP_ATND_PROV.ATTEND_TO_DATE AS ATTEND_TO_DATE,
    RAW_HSP_ATND_PROV.PROV_ID AS PROV_ID,
    RAW_HSP_ATND_PROV.ED_ATTEND_YN AS ED_ATTEND_YN,
    RAW_HSP_ATND_PROV.CM_CT_OWNER_ID AS CM_CT_OWNER_ID,
    RAW_HSP_ATND_PROV.PAT_ENC_CSN_ID AS PAT_ENC_CSN_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_HSP_ATND_PROV.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_bkp", "RAW_HSP_ATND_PROV") }} RAW_HSP_ATND_PROV
    

{% if is_incremental() %}
    WHERE RAW_HSP_ATND_PROV.LAST_MODIFIED_DATE > (select COALESCE(max(STG_HSP_ATND_PROV.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        