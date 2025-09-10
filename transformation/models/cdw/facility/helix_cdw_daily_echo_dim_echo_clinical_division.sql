
--Model to load incremental data from DIM_ECHO_CLINICAL_DIVISION

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_ECHO_CLINICAL_DIVISION',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ECHO_CLINICAL_DIVISION'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}","TRUNCATE TABLE {{this}}"],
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
            (SELECT MAX(CLINICAL_DIVISION_ID_SK) 
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_ECHO_CLINICAL_DIVISION')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY sec_cd) AS CLINICAL_DIVISION_ID_SK,
    IFF(CLINICAL_DIVISION_DESCRIPTION IS NULL, 'BLANK', TRIM(CLINICAL_DIVISION_DESCRIPTION)) AS CLINICAL_DIVISION_DESCRIPTION,
    STG_CLARITY_ECHO_CLINICAL_DIVISION.SEC_CD AS SEC_CD,
    'ECHO' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_echo_clinical_division") }} STG_CLARITY_ECHO_CLINICAL_DIVISION

    

{% if is_incremental() %}
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        