
--Model to load incremental data from STG_CLARITY_DEPARTMENT_GROUPER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_DEPARTMENT_GROUPER',
    unique_key=['DEPARTMENT_ID','GROUPER_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_DEP'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}", "{{ set_query_tagging() }}"],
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
    D.DEPARTMENT_ID, 
    D.GROUPER_CODE, 
    D.GROUPER_TYPE, 
    D.GROUP_ID, 
    D.GROUP_DESCRIPTION ,
    'EPIC' as DATA_SOURCE_NAME,
    D.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM (
    SELECT 
        11 AS GROUPER_CODE, 
        'DEP' AS GROUPER_TYPE,  
        DEPARTMENT_ID, 
        STG_CLARITY_DEP.RPT_GRP_ELEVEN_C AS GROUP_ID, 
        STG_CLARITY_ZC_DEP_RPT_GRP_11.NAME AS GROUP_DESCRIPTION,
        STG_CLARITY_DEP.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
    FROM {{ ref("helix_stg_daily_epic_stg_clarity_dep") }}  AS STG_CLARITY_DEP 
    JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_dep_rpt_grp_11") }}  AS STG_CLARITY_ZC_DEP_RPT_GRP_11
        ON STG_CLARITY_ZC_DEP_RPT_GRP_11.RPT_GRP_ELEVEN_C = STG_CLARITY_DEP.RPT_GRP_ELEVEN_C 
    WHERE STG_CLARITY_DEP.RPT_GRP_ELEVEN_C IS NOT NULL

    UNION

    SELECT 
        31 AS GROUPER_CODE, 
        'DEP' AS GROUPER_TYPE, 
        DEPARTMENT_ID, 
        STG_CLARITY_DEP.RPT_GRP_THIRTYONE_C AS GROUP_ID, 
        STG_CLARITY_ZC_DEP_RPT_GRP_31.NAME AS GROUP_DESCRIPTION,
        STG_CLARITY_DEP.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE 
    FROM {{ ref("helix_stg_daily_epic_stg_clarity_dep") }}  AS STG_CLARITY_DEP 
    JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_dep_rpt_grp_31") }} AS STG_CLARITY_ZC_DEP_RPT_GRP_31
        ON STG_CLARITY_ZC_DEP_RPT_GRP_31.DEP_RPT_GRP_31_C = STG_CLARITY_DEP.RPT_GRP_THIRTYONE_C
    WHERE STG_CLARITY_DEP.RPT_GRP_THIRTYONE_C IS NOT NULL
) AS D



{% if is_incremental() %}
    WHERE D.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_DEPARTMENT_GROUPER.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        