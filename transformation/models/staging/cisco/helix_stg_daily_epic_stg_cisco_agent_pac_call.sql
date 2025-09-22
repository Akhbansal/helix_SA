
--Model to load incremental data from STG_CISCO_AGENT_PAC_CALL

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CISCO_AGENT_PAC_CALL',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw', 'FACT_CALL_CENTER_CALL'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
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

WITH IDLE_EVENT AS (
    SELECT
        A.AGENT_FULL_NAME             AS AGENTNAME,
        A.AGENT_TEAM                  AS AGENTTEAM,
        A.DEPARTMENT                  AS DEPARTMENT,
        CASE
            WHEN upper(DI.DESCRIPTION) = 'SIGNON'       THEN
                'AGENT SIGN ON'
            WHEN upper(DI.DESCRIPTION) = 'SIGN OFF'      THEN
                'AGENT SIGN OFF'
            ELSE
                'AGENT IDLE'
        END                           EVENTTYPE,
        I.IDLE_DATE_TIME              AS EVENTDATE,
        I.START_TIME                  AS EVENTSTART,
        I.END_TIME                    AS EVENTEND,
        DURATION                      AS EVENTDUR,
        'N/A'                         AS ANI,
        'N/A'                         AS APPNAME,
        'EVENT REASON'                AS XFERSTATUS,
        CASE
            WHEN upper(DI.DESCRIPTION) = 'SIGNON'       THEN                 'SYS DEFAULT'
            WHEN upper(DI.DESCRIPTION) = 'SIGN OFF'      THEN                 'SYS DEFAULT'
            ELSE                 TO_CHAR(DI.DESCRIPTION) END EVENT_DISPOSITION,
        0                             AS WAITTIME,
        0                             AS TALKTIME,
        0                             AS HOLDTIME,
        0                             AS WRAPTIME,
        NULL                          AS DISCALLTYPE,
        NULL       AS DISDISPOSITION,
        NULL                          AS ANSWER,
        NULL                          AS CALL_DETAIL_LINK,
        I.IDLE_DATE              AS DATEKEY,
        I.AGENT_ID                   AS AGENTKEY,
        NULL                          AS EVENT_DURATION,
        NULL                          AS CONTACT_NAME,
        A.AGENT_ORGANIZATION, 
        I.LAST_MODIFIED_DATE
    FROM
        --{{ ref('helix_cdw_daily_epic_fact_call_center_agent_idle') }} I
        {{ source('helix_analytics_de_proj_cdw','FACT_CALL_CENTER_AGENT_IDLE') }} I
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CALL_CENTER_IDLE_CODE') }}     DI ON DI.CALL_CENTER_IDLE_ID_SK = I.CALL_CENTER_IDLE_ID
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CALL_CENTER_AGENT') }}    A ON A.AGENT_ID_SK = I.AGENT_ID

)

, CALL_EVENT AS (
    SELECT
        A.AGENT_FULL_NAME              AS AGENTNAME,
        A.AGENT_TEAM                   AS AGENTTEAM,
        A.DEPARTMENT                   AS DEPARTMENT,
        I.CALL_EVENT                   AS EVENTTYPE,
        I.CALL_DATETIME                AS EVENTDATE,
        I.CALL_START_DATETIME         AS EVENTSTART,
        I.CALL_DATE                    AS EVENTEND,
        I.ADJUSTED_DURATION               AS EVENTDUR,
        I.PHONE_NUMBER                 AS ANI,
        DI.ENTERPRISE_NAME             AS APPNAME,
        I.XFER_STATUS                  AS XFERSTATUS,
        I.CALL_DISPOSITION             AS EVENTDISPOSITION,
        I.IN_DELAY                     AS WAITTIME,
        I.TALK_TIME                    AS TALKTIME,
        I.HOLD_TIME                    AS HOLDTIME,
        I.WORK_TIME                    AS WRAPTIME,
        I.DISPOSITION_CALL_TYPE        AS DISCALLTYPE,
        TO_CHAR(I.IN_DISPOSITION)       AS DISDISPOSITION,
        CASE
            WHEN upper(C.QUESTION_NAME) = '3002_OVERALLEXP' THEN
                C.ANSWER
        END                            CSAT_SCORE,
        CASE
            WHEN upper(C.QUESTION_NAME) = '3002_OVERALLEXP' THEN
                C.SURVEY_UNC_PATH
        END                            CALL_DETAIL_LINK,
        I.CALL_DATE                AS DATEKEY,
        I.AGENT_ID                   AS AGENTKEY,
        I.EVENT_DURATION               AS EVENT_DURATION,
        I.CONTACT_NAME                 AS CONTACT_NAME,
        A.AGENT_ORGANIZATION,
        I.LAST_MODIFIED_DATE
    FROM
        --{{ ref('helix_cdw_daily_epic_fact_call_center_call') }}    I
        {{ source('helix_analytics_de_proj_cdw','FACT_CALL_CENTER_CALL') }} I
        LEFT OUTER JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CALL_CENTER_QUEUE') }}     DI ON DI.QUEUE_ID_SK = I.QUEUE_ID
        LEFT OUTER JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CALL_CENTER_AGENT') }}     A ON A.AGENT_ID_SK = I.AGENT_ID
        LEFT OUTER JOIN {{ source('helix_analytics_de_proj_cdw','FACT_CALL_CENTER_CSAT') }}    C ON I.CALL_ID = C.CALL_ID
                                                            AND C.QUESTION_NAME = '3002_OVERALLEXP'

)

, AGENT_EVENT AS (
    SELECT
        *
    FROM
        CALL_EVENT
    UNION
    SELECT
        *
    FROM
        IDLE_EVENT
)


, AVAILBLE_EVENT AS (
    SELECT
        AGENTNAME,
        AGENTTEAM,
        DEPARTMENT,
        EVENTTYPE,
        EVENTDATE,
        EVENTSTART,
        LAG(EVENTEND)
        OVER(PARTITION BY AGENTKEY, DATEKEY
             ORDER BY
                 EVENTSTART, EVENTEND
        )                   AS PRE_EVENT_END,
        EVENTEND,
        EVENTDUR,
        ANI,
        APPNAME,
        XFERSTATUS,
        EVENTDISPOSITION,
        WAITTIME,
        TALKTIME,
        HOLDTIME,
        WRAPTIME,
        DISCALLTYPE,
        DISDISPOSITION,
        CSAT_SCORE,
        CALL_DETAIL_LINK,
        DATEKEY,
        AGENTKEY,
        EVENT_DURATION,
        CONTACT_NAME,
        AGENT_ORGANIZATION,
        ( TO_DATE(TO_CHAR(EVENTSTART, 'YYYY-MM-DD HH24:MI:SS'), 'YYYY-MM-DD HH24:MI:SS') - LAG(TO_DATE(TO_CHAR(EVENTEND, 'YYYY-MM-DD HH24:MI:SS'),
        'YYYY-MM-DD HH24:MI:SS'))
                                                                                           OVER(PARTITION BY AGENTKEY, DATEKEY
                                                                                                ORDER BY
                                                                                                    EVENTSTART
        ) ) * 24 * 60 * 60         AS GAP,
        LAST_MODIFIED_DATE
    FROM
        AGENT_EVENT C
    ORDER BY
        AGENTNAME,
        EVENTSTART,
        EVENTEND
)


, AGENT_EVENT_VIEW AS (
    SELECT
        *
    FROM
        (
            SELECT
                AGENTNAME,
                AGENTTEAM,
                DEPARTMENT,
                EVENTTYPE,
                EVENTDATE,
                EVENTSTART,
                EVENTEND,
                EVENTDUR,
                ANI,
                APPNAME,
                XFERSTATUS,
                EVENTDISPOSITION,
                WAITTIME,
                TALKTIME,
                HOLDTIME,
                WRAPTIME,
                DISCALLTYPE,
                DISDISPOSITION,
                CSAT_SCORE,
                CALL_DETAIL_LINK,
                DATEKEY,
                EVENT_DURATION,
                CONTACT_NAME,
                AGENT_ORGANIZATION,
                AGENTKEY,
                LAST_MODIFIED_DATE
            FROM
                AGENT_EVENT
            UNION
            SELECT
                AGENTNAME,
                AGENTTEAM,
                DEPARTMENT,
                'AVAILABLE TIME'  AS EVENTTYPE,
                EVENTDATE,
                DATEADD(SECOND, 1, PRE_EVENT_END) AS EVENTSTART,
                DATEADD(SECOND, -1, EVENTSTART) AS EVENTEND,

               
                TRUNC(GAP)-1       AS EVENTDUR,
                NULL      AS ANI,
                'N/A'             AS APPNAME,
                'EVENT REASON'    AS XFERSTATUS,
                'SYS DEFAULT'     AS EVENTDISPOSITION,
                0                 AS WAITTIME,
                0                 AS TALKTIME,
                0                 AS HOLDTIME,
                0                 AS WRAPTIME,
                NULL              AS DISCALLTYPE,
                NULL              AS DISDISPOSITION,
                NULL              AS CSAT_SCORE,
                'N/A'             AS CALL_DETAIL_LINK,
                DATEKEY,
                EVENT_DURATION,
                CONTACT_NAME,
                AGENT_ORGANIZATION,
                AGENTKEY,
                LAST_MODIFIED_DATE
            FROM
                AVAILBLE_EVENT
            WHERE
                TRUNC(GAP)-1 > 0
        )
    ORDER BY
        AGENTNAME,
        DATEKEY,
        EVENTSTART
),

CTE AS (
SELECT
    AGENTNAME,
    AGENTTEAM,
    DEPARTMENT,
    EVENTTYPE,
    TO_DATE(TO_CHAR(EVENTDATE, 'YYYY-MM-DD HH24:MI:SS'), 'YYYY-MM-DD HH24:MI:SS')           AS EVENTDATE,
    TO_DATE(TO_CHAR(EVENTSTART, 'YYYY-MM-DD HH24:MI:SS'), 'YYYY-MM-DD HH24:MI:SS')          AS EVENTSTART,
    TO_DATE(TO_CHAR(EVENTEND, 'YYYY-MM-DD HH24:MI:SS'), 'YYYY-MM-DD HH24:MI:SS')            AS EVENTEND,
    EVENTDUR,
    ANI,
    CASE
        WHEN TRIM(CONTACT_NAME) IS NULL THEN
            APPNAME
        ELSE
            CONTACT_NAME
    END                                                                                     APPNAME,
    CONTACT_NAME,
    XFERSTATUS,
    EVENTDISPOSITION,
    WAITTIME,
    TALKTIME,
    HOLDTIME,
    WRAPTIME,
    DISCALLTYPE,
    DISDISPOSITION,
    CSAT_SCORE,
    CALL_DETAIL_LINK,
    DATEKEY,
    AGENT_ORGANIZATION,
    AGENTKEY,
    LAST_MODIFIED_DATE
FROM
    AGENT_EVENT_VIEW
)
        
SELECT 
    CTE.AGENTNAME AS AGENTNAME,
    CTE.AGENTTEAM AS AGENTTEAM,
    CTE.DEPARTMENT AS DEPARTMENT,
    CTE.EVENTTYPE AS EVENTTYPE,
    CTE.EVENTDATE AS EVENTDATE,
    CTE.EVENTSTART AS EVENTSTART,
    CTE.EVENTEND AS EVENTEND,
    CTE.EVENTDUR AS EVENTDUR,
    CTE.ANI AS ANI,
    CTE.APPNAME AS APPNAME,
    CTE.CONTACT_NAME AS CONTACT_NAME,
    CTE.XFERSTATUS AS XFERSTATUS,
    CTE.EVENTDISPOSITION AS EVENTDISPOSITION,
    CTE.WAITTIME AS WAITTIME,
    CTE.TALKTIME AS TALKTIME,
    CTE.HOLDTIME AS HOLDTIME,
    CTE.WRAPTIME AS WRAPTIME,
    CTE.DISCALLTYPE AS DISCALLTYPE,
    CTE.DISDISPOSITION AS DISDISPOSITION,
    CTE.CSAT_SCORE AS CSAT_SCORE,
    CTE.CALL_DETAIL_LINK AS CALL_DETAIL_LINK,
    --CTE.DATEKEY AS DATEKEY,
    TO_CHAR(CTE.DATEKEY, 'YYYYMMDD')::INT as DATEKEY,
    CTE.AGENT_ORGANIZATION AS AGENT_ORGANIZATION,
    CTE.AGENTKEY AS AGENTKEY,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE
    
{% if is_incremental() %}
    WHERE --CTE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CISCO_AGENT_PAC_CALL.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
       {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        