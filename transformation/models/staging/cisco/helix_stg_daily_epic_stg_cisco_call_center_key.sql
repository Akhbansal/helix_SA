
--Model to load incremental data from STG_CISCO_CALL_CENTER_KEY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CISCO_CALL_CENTER_KEY',
    unique_key=['RECOVERYKEY'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_cisco', 'RAW_T_TERMINATION_CALL_DETAIL'),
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
SELECT ROUTERCALLKEYDAY, ROUTERCALLKEY ,RECOVERYKEY ,min(ROUTERCALLKEYSEQUENCENUMBER), LAST_MODIFIED_DATE
FROM {{ source('helix_analytics_de_proj_raw_cisco','RAW_T_TERMINATION_CALL_DETAIL') }} 
WHERE ROUTERCALLKEY=0 AND ROUTERCALLKEYDAY = 0
--and DATETIME BETWEEN to_date('$$StartDate','mm/dd/yyyy hh24:mi:ss') and to_date('$$EndDate','mm/dd/yyyy hh24:mi:ss')
GROUP BY ROUTERCALLKEY, ROUTERCALLKEYDAY ,  RECOVERYKEY, LAST_MODIFIED_DATE

UNION


SELECT ROUTERCALLKEYDAY, ROUTERCALLKEY,   min(RECOVERYKEY ) ,min(ROUTERCALLKEYSEQUENCENUMBER), LAST_MODIFIED_DATE
FROM {{ source('helix_analytics_de_proj_raw_cisco','RAW_T_TERMINATION_CALL_DETAIL') }} 
WHERE ROUTERCALLKEY<>0 AND ROUTERCALLKEYDAY <> 0
--and DATETIME BETWEEN to_date('$$StartDate','mm/dd/yyyy hh24:mi:ss') and to_date('$$EndDate','mm/dd/yyyy hh24:mi:ss')
GROUP BY ROUTERCALLKEY, ROUTERCALLKEYDAY, LAST_MODIFIED_DATE
)
        
SELECT 
    (SELECT CASE WHEN MAX(CALL_DURABLE_KEY)=NULL THEN 1 ELSE MAX(CALL_DURABLE_KEY)+1 END AS CALL_DURABLE_KEY FROM {{this}}) AS CALL_DURABLE_KEY,
    CTE.ROUTERCALLKEY AS ROUTER_CALL_KEY,
    CTE.ROUTERCALLKEYDAY AS ROUTER_CALL_KEY_DAY,
    CONCAT(TO_CHAR(ROUTERCALLKEYDAY),TO_CHAR(ROUTERCALLKEY)) AS CALL_ID,
    CTE.RECOVERYKEY AS RECOVERYKEY,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE
    
{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CISCO_CALL_CENTER_KEY.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        