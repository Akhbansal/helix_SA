
--Model to load incremental data from DIM_FPSC_SPECIALTY_TYPE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_FPSC_SPECIALTY_TYPE',
    unique_key='NATIVE_FPSC_SPECIALTY_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_SER_RPT_GRP_7'),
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

    STG_CLARITY_ZC_SER_RPT_GRP_7.RPT_GRP_SEVEN AS NATIVE_FPSC_SPECIALTY_ID,
    COALESCE(
            (SELECT MAX(FPSC_SPECIALTY_ID_SK)
            FROM {{ this }}), 0
    ) + ROW_NUMBER() OVER (ORDER BY STG_CLARITY_ZC_SER_RPT_GRP_7.RPT_GRP_SEVEN) AS FPSC_SPECIALTY_ID_SK,

    STG_CLARITY_ZC_SER_RPT_GRP_7.NAME AS FPSC_SPECIALTY_DESCRIPTION,
    STG_CLARITY_ZC_SER_RPT_GRP_7.ABBR AS FPSC_SPECIALTY_CODE,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_zc_ser_rpt_grp_7") }} STG_CLARITY_ZC_SER_RPT_GRP_7
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(STG_CLARITY_ZC_SER_RPT_GRP_7.RPT_GRP_SEVEN) = lower(C.NATIVE_FPSC_SPECIALTY_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        