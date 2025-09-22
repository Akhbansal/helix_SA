-- TRunc & Reload
--Model to load incremental data from 

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PREM_STNDRD_ADMSN_TYP_REF',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_PREMIER_STANDARD_ADMISSION_TYPE_REFERENCE'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","truncate table  IF EXISTS {{this}} ","{{ set_query_tagging() }}"],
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

    TYP_REF.ADMIT_TYPE as ADMIT_TYPE,
    TYP_REF.ADMIT_TYPE_DESC as ADMIT_TYPE_DESCRIPTION,
    'PREMIER' AS DATA_SOURCE_NAME,
    TYP_REF.SOURCE_LAST_MODIFIED_UTC as LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_PREMIER_STANDARD_ADMISSION_TYPE_REFERENCE") }} TYP_REF

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
