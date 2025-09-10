
--Model to load incremental data from STG_CLARITY_ZC_SER_RPT_GRP_7

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_ZC_SER_RPT_GRP_7',
    unique_key='rpt_grp_seven',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_ZC_SER_RPT_GRP_7'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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
            (SELECT MAX(STG_CLARITY_ZC_SER_RPT_GRP_7.STG_FPSC_SPECIALTY_ID_SK)
            FROM {{ this }}), 0
    ) + ROW_NUMBER() OVER (ORDER BY RAW_CLARITY_ZC_SER_RPT_GRP_7.RPT_GRP_SEVEN) AS STG_FPSC_SPECIALTY_ID_SK,
    RAW_CLARITY_ZC_SER_RPT_GRP_7.RPT_GRP_SEVEN AS RPT_GRP_SEVEN,
    TRIM(RAW_CLARITY_ZC_SER_RPT_GRP_7.NAME) AS NAME,
    TRIM(RAW_CLARITY_ZC_SER_RPT_GRP_7.ABBR) AS ABBR,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_ZC_SER_RPT_GRP_7") }} RAW_CLARITY_ZC_SER_RPT_GRP_7
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_CLARITY_ZC_SER_RPT_GRP_7.rpt_grp_seven) = lower(C.rpt_grp_seven))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        