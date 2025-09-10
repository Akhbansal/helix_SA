
--Model to load incremental data from DIM_PSI_IQI_VERSION

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_PSI_IQI_VERSION',
    unique_key='PSI_IQI_VERSION',
    pre_hook=["{{ get_materialization() }}",
    "{{ set_query_tagging() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_PSI_IQI_VERSION'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}"],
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
            (SELECT MAX(PSI_IQI_VERSION_ID_SK) 
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_PSI_IQI_VERSION')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY PSI_IQI_VERSION) AS PSI_IQI_VERSION_ID_SK,
    STG_CLARITY_PSI_IQI_VERSION.VERSION_START_DT AS VERSION_START_DATE,
    STG_CLARITY_PSI_IQI_VERSION.VERSION_END_DT AS VERSION_END_DATE,
    STG_CLARITY_PSI_IQI_VERSION.PSI_IQI_VERSION AS PSI_IQI_VERSION,
    STG_CLARITY_PSI_IQI_VERSION.ACTIVE_FLAG AS ACTIVE_FLAG,
    'EPIC' AS DATA_SOURCE_NAME,
    CURRENT_TIMESTAMP() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_psi_iqi_version") }} STG_CLARITY_PSI_IQI_VERSION
    

{% if is_incremental() %}
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        