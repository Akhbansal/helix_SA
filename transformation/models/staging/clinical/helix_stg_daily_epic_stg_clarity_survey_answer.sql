
--Model to load incremental data from STG_CLARITY_SURVEY_ANSWER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_SURVEY_ANSWER',
    unique_key='SURVEY_ANSWER_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw', 'DIM_SURVEY_QUESTION'),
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
    select t.survey_id, 
    t.LAST_MODIFIED_DATE,
    CASE 
        WHEN t.medrec IS NULL THEN -1
        WHEN LENGTH(REPLACE(t.medrec, ' ', '')) < 8 THEN -1
        WHEN t.edw_patientid IS NULL THEN 0
        ELSE t.edw_patientid
    END AS edw_patientid,

    CASE 
        WHEN t.encno IS NULL AND t.acctno IS NULL THEN -1
        WHEN t.edw_enc_inpatientid IS NOT NULL THEN t.edw_enc_inpatientid
        WHEN t.edw_acct_inpatientid IS NOT NULL 
            AND TO_NUMBER(SUBSTR(t.acctno, POSITION('-' IN t.acctno) + 1, LENGTH(t.acctno))) = 1 
            THEN t.edw_acct_inpatientid
        WHEN t.edw_acct_inpatientid IS NOT NULL 
            AND TO_NUMBER(SUBSTR(t.acctno, POSITION('-' IN t.acctno) + 1, LENGTH(t.acctno))) > 1 
            THEN -2
        ELSE 0 
    END AS edw_enc_inpatientid,

    pg.value AS value,
    s.SURVEY_NAME_ID_SK,
    q.SURVEY_QUESTION_ID_SK,
    TO_NUMBER(REPLACE(t.rec_date, '-', '')) AS datekey,
    s.DATA_SOURCE_NAME,
    pg.numeric_value,


    CASE 
        WHEN t.dis_date IS NULL THEN -1 
        ELSE TO_NUMBER(REPLACE(t.dis_date, '-', '')) 
    END AS dis_datekey,
    NULL AS sentiment,
    (SELECT D.SERVICE_AREA_NAME FROM {{ ref("helix_cdw_daily_epic_dim_facility_careunit") }} D WHERE NATIVE_SERVICE_AREA_ID = '{{ var('fact_survey_answer')['ServiceAreaId'] }}'
    AND IS_SERVICE_AREA_YN = 'Y') AS SERVICE_AREA_NAME,
    q.domain
    FROM {{ ref("helix_stg_daily_epic_stg_clarity_pg_survey_temp") }} t

    JOIN {{ ref("helix_stg_daily_epic_stg_clarity_pg_response_analysis") }} pg 
        ON pg.value = t.PATIENT_LEVEL_DATA_KEY

    LEFT JOIN {{ ref("helix_cdw_daily_epic_dim_survey_question") }} q 
        ON q.CODE_NAME = pg.varname 
        AND q.service = t.survey_service

    LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_SURVEY_NAME") }} s 
        ON s.survey_type = '{{ var('fact_survey_answer')['SurveyType'] }}' 
        AND s.SURVEY_name = '{{ var('fact_survey_answer')['SurveyName_PG'] }}'
        AND s.DATA_SOURCE_NAME = '{{ var('fact_survey_answer')['SourceInpatient'] }}'


    union



    select t.survey_id, 
    t.LAST_MODIFIED_DATE,
    CASE 
        WHEN t.medrec IS NULL THEN -1
        WHEN LENGTH(REPLACE(t.medrec, ' ', '')) < 8 THEN -1
        WHEN t.edw_patientid IS NULL THEN 0
        ELSE t.edw_patientid
    END AS edw_patientid,

    CASE 
        WHEN t.encno IS NULL AND t.acctno IS NULL THEN -1
        WHEN t.edw_enc_inpatientid IS NOT NULL THEN t.edw_enc_inpatientid
        WHEN t.edw_acct_inpatientid IS NOT NULL 
            AND TO_NUMBER(SUBSTR(t.acctno, POSITION('-' IN t.acctno) + 1, LENGTH(t.acctno))) = 1 
            THEN t.edw_acct_inpatientid
        WHEN t.edw_acct_inpatientid IS NOT NULL 
            AND TO_NUMBER(SUBSTR(t.acctno, POSITION('-' IN t.acctno) + 1, LENGTH(t.acctno))) > 1 
            THEN -2
        ELSE 0 
    END AS edw_enc_inpatientid,

    pg.value as value,
    s.SURVEY_NAME_ID_SK,
    q.SURVEY_QUESTION_ID_SK,
    to_number(replace(t.rec_date, '-', '')) as datekey,
    s.DATA_SOURCE_NAME,
    pg.numeric_value,

    case when t.dis_date is null then -1 else to_number(replace(t.dis_date, '-', '')) end as dis_datekey,
    null as sentiment,

    (select D.SERVICE_AREA_NAME from {{ ref("helix_cdw_daily_epic_dim_facility_careunit") }} D where NATIVE_SERVICE_AREA_ID = '{{ var('fact_survey_answer')['ServiceAreaId'] }}' 
        and IS_SERVICE_AREA_YN = 'Y') as SERVICE_AREA_NAME,

    q.domain

    from {{ ref("helix_stg_daily_epic_stg_clarity_pg_survey_temp") }} t

    join {{ ref("helix_stg_daily_epic_stg_clarity_pg_response_demographics") }} pg 
    on pg.value = t.PATIENT_LEVEL_DATA_KEY

    left join {{ ref("helix_cdw_daily_epic_dim_survey_question") }} q 
    on q.CODE_NAME = pg.varname 
    and q.service = t.survey_service

    left join {{ source("helix_analytics_de_proj_cdw", "DIM_SURVEY_NAME") }} s 
    on s.survey_type = '{{ var('fact_survey_answer')['SurveyType'] }}' 
    and s.SURVEY_name = '{{ var('fact_survey_answer')['SurveyName_Demo'] }}'
    and s.DATA_SOURCE_NAME = '{{ var('fact_survey_answer')['SourceInpatient'] }}'

    union


    select t.survey_id,
    t.LAST_MODIFIED_DATE,
    case 
        when t.medrec is null then -1
        when length(replace(t.medrec, ' ', '')) < 8 then -1
        when t.edw_patientid is null then 0
        else t.edw_patientid 
    end as edw_patientid,
    case 
        when t.encno is null and t.acctno is null then -1
        when t.edw_enc_inpatientid is not null then t.edw_enc_inpatientid
        when t.edw_acct_inpatientid is not null 
                and to_number(substr(t.acctno, position('-' in t.acctno) + 1, length(t.acctno))) = 1
                then t.edw_acct_inpatientid
        when t.edw_acct_inpatientid is not null 
                and to_number(substr(t.acctno, position('-' in t.acctno) + 1, length(t.acctno))) > 1 
                then -2
        else 0 
    end as edw_enc_inpatientid,
    pg.value as value,
    s.SURVEY_NAME_ID_SK,
    q.SURVEY_QUESTION_ID_SK,
    to_number(replace(t.rec_date, '-', '')) as datekey,
    s.DATA_SOURCE_NAME,
    pg.numeric_value,
    case 
        when t.dis_date is null then -1 
        else to_number(replace(t.dis_date, '-', '')) 
    end as dis_datekey,
    null as sentiment,
    (select D.SERVICE_AREA_NAME from {{ ref("helix_cdw_daily_epic_dim_facility_careunit") }} D where NATIVE_SERVICE_AREA_ID = '{{ var('fact_survey_answer')['ServiceAreaId'] }}' 
            and IS_SERVICE_AREA_YN = 'Y') as SERVICE_AREA_NAME,
    q.domain

    from {{ ref("helix_stg_daily_epic_stg_clarity_pg_survey_temp") }} t

    join  {{ ref("helix_stg_daily_epic_stg_clarity_pg_response_hcahps") }} pg
        on pg.value = t.PATIENT_LEVEL_DATA_KEY

    left join {{ ref("helix_cdw_daily_epic_dim_survey_question") }} q 
        on q.CODE_NAME = pg.varname 
        and q.service = t.survey_service

    left join {{ source("helix_analytics_de_proj_cdw", "DIM_SURVEY_NAME") }} s 
        on s.survey_type = '{{ var('fact_survey_answer')['SurveyType'] }}' 
        and s.SURVEY_name = '{{ var('fact_survey_answer')['SurveyName_HCAHPS'] }}'
        and s.DATA_SOURCE_NAME = '{{ var('fact_survey_answer')['SourceInpatient'] }}'

    union



    select t.survey_id,
    t.LAST_MODIFIED_DATE,
        case 
            when t.medrec is null then -1
            when length(replace(t.medrec, ' ', '')) < 8 then -1
            when t.edw_patientid is null then 0
            else t.edw_patientid 
        end as edw_patientid,
        case 
            when t.encno is null and t.acctno is null then -1
            when t.edw_enc_inpatientid is not null then t.edw_enc_inpatientid
            when t.edw_acct_inpatientid is not null 
                and to_number(substr(t.acctno, position('-' in t.acctno) + 1, length(t.acctno))) = 1 
                then t.edw_acct_inpatientid
            when t.edw_acct_inpatientid is not null 
                and to_number(substr(t.acctno, position('-' in t.acctno) + 1, length(t.acctno))) > 1 
                then -2
            else 0 
        end as edw_enc_inpatientid,
        pg.value as value,
        s.SURVEY_NAME_ID_SK,
        q.SURVEY_QUESTION_ID_SK,
        to_number(replace(t.rec_date, '-', '')) as datekey,
        s.DATA_SOURCE_NAME,
        null as numeric_value,
        case 
            when t.dis_date is null then -1 
            else to_number(replace(t.dis_date, '-', '')) 
        end as dis_datekey,
        pg.sentiment,
        (
            select D.SERVICE_AREA_NAME 
            from {{ ref("helix_cdw_daily_epic_dim_facility_careunit") }} D 
            where NATIVE_SERVICE_AREA_ID = '{{ var('fact_survey_answer')['ServiceAreaId'] }}' 
            and IS_SERVICE_AREA_YN = 'Y'
        ) as SERVICE_AREA_NAME,
        q.domain
    from {{ ref("helix_stg_daily_epic_stg_clarity_pg_survey_temp") }} t


    join {{ ref("helix_stg_daily_epic_stg_clarity_pg_response_comments") }} pg
        on pg.value = t.PATIENT_LEVEL_DATA_KEY

    left join {{ ref("helix_cdw_daily_epic_dim_survey_question") }} q 
        on q.CODE_NAME = pg.varname 
        and q.service = t.survey_service
    left join {{ source("helix_analytics_de_proj_cdw", "DIM_SURVEY_NAME") }} s 
        on s.survey_type = '{{ var('fact_survey_answer')['SurveyType'] }}' 
        and s.SURVEY_name ='{{ var('fact_survey_answer')['SurveyName_Comments'] }}'
        and s.DATA_SOURCE_NAME = '{{ var('fact_survey_answer')['SourceInpatient'] }}'
)

        
SELECT 
    (SELECT CASE WHEN MAX(SURVEY_ANSWER_ID)=NULL THEN 1 ELSE MAX(SURVEY_ANSWER_ID)+1 END AS SURVEY_ANSWER_ID FROM {{this}}) AS SURVEY_ANSWER_ID,
    CTE.VALUE AS RESPONSE,
    NULL AS NUMERIC_RESPONSE,-- incomple condition in STTM
    0 AS SURVEY_QUESTION_ORDER,
    CTE.SURVEY_QUESTION_ID_SK AS SURVEY_QUESTION_ID,
    CTE.SURVEY_NAME_ID_SK AS SURVEY_NAME_ID,
    CTE.datekey AS SURVEY_RESPONSE_DATE,
    CTE.edw_patientid AS PATIENT_ID,
    CTE.edw_enc_inpatientid AS INPATIENT_ID,
    CTE.survey_id AS SURVEY_ID,
    CASE 
        WHEN LENGTH(CTE.DIS_DATEKEY) < 8 THEN TO_VARCHAR(CTE.DIS_DATEKEY) || '01'
        ELSE TO_VARCHAR(CTE.DIS_DATEKEY)
    END AS DISCHARGE_DATE,
    CTE.sentiment AS SENTIMENT,
    NULL AS CMS_RPT_FLAG,
    CTE.SERVICE_AREA_NAME AS SERVICE_AREA_DESCRIPTION,
    NULL AS RESPONSE_BOX,-- incomple condition in STTM
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE
    

{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_SURVEY_ANSWER.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        