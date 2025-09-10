
--Model to load incremental data from STG_CISCO_CALL_CENTER_QUEUE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CISCO_CALL_CENTER_QUEUE',
    unique_key=['ORGANIZATION','COMPANY','DEPARTMENT','LOB','TYPE_OF_CALL','CALL_TYPE','LANGUAGE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_cisco','RAW_CC_CALL_TYPE'),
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

WITH CTE AS (
    SELECT
    CALLTYPEID
    , ENTERPRISENAME
    , COMPANY
    , "ORGANIZATION"
    , DEPARTMENT
    , CALL_TYPE
    , "LOB"
    , TYPE_OF_CALL
    , LANGUAGE
    , INCLUDE_FCR
    ,LAST_MODIFIED_DATE
    
    FROM {{ source('helix_analytics_de_proj_raw_cisco','RAW_CC_CALL_TYPE') }}

    UNION


    SELECT
    distinct NVL(t.CALLTYPEID,0)
    , NVL(ct.ENTERPRISENAME,'Unspecified')
    , NVL(ct.COMPANY,'Unspecified')
    , NVL(ct.ORGANIZATION,'Unspecified')
    , NVL(ct.DEPARTMENT,'Unspecified')
    , NVL(ct.CALL_TYPE,'Unspecified')
    , NVL(ct.LOB,'Unspecified')
    , NVL(ct.TYPE_OF_CALL,'Unspecified')
    , NVL(ct.LANGUAGE,'Unspecified')
    , NVL(ct.Include_FCR,'Unspecified')
    , ct.LAST_MODIFIED_DATE
    FROM {{ source('helix_analytics_de_proj_raw_cisco','RAW_T_TERMINATION_CALL_DETAIL')}} t
    LEFT JOIN  {{ source('helix_analytics_de_proj_raw_cisco','RAW_CC_CALL_TYPE') }} ct ON ct.CALLTYPEID = t.CALLTYPEID
)
        
SELECT 
    (SELECT CASE WHEN MAX(QUEUE_ID_SK)=NULL THEN 1 ELSE MAX(QUEUE_ID_SK)+1 END AS QUEUE_ID_SK FROM {{this}}) AS QUEUE_ID_SK,
    CTE.ORGANIZATION AS ORGANIZATION,
    CTE.COMPANY AS COMPANY,
    CTE.DEPARTMENT AS DEPARTMENT,
    CTE.LOB AS LOB,
    CTE.CALL_TYPE AS CALL_TYPE,
    CTE.LANGUAGE AS LANGUAGE,
    CTE.TYPE_OF_CALL AS TYPE_OF_CALL,
    CTE.CALLTYPEID AS CALL_TYPE_ID,
    CTE.ENTERPRISENAME AS ENTERPRISE_NAME, 
    CTE.INCLUDE_FCR AS FCR_ELIGIBLE,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE
    
{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CISCO_CALL_CENTER_QUEUE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        