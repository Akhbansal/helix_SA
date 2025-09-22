
--Model to load incremental data from STG_CLARITY_SURVEY_ANSWER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_SURVEY_ANSWER',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
          source('helix_analytics_de_proj_stg', 'STG_CLARITY_PG_SURVEY_TEMP'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","TRUNCATE TABLE {{this}}","{{ set_query_tagging() }}"],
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
    END AS edw_patientid

    ,CASE 
        WHEN t.encno IS NULL AND t.acctno IS NULL THEN -1
        WHEN t.edw_enc_inpatientid IS NOT NULL THEN t.edw_enc_inpatientid
        WHEN t.edw_acct_inpatientid IS NOT NULL 
            AND TO_NUMBER(SUBSTR(t.acctno, POSITION('-' IN t.acctno) + 1, LENGTH(t.acctno))) = 1 
            THEN t.edw_acct_inpatientid
        WHEN t.edw_acct_inpatientid IS NOT NULL 
            AND TO_NUMBER(SUBSTR(t.acctno, POSITION('-' IN t.acctno) + 1, LENGTH(t.acctno))) > 1 
            THEN -2
        ELSE 0 
    END AS edw_enc_inpatientid ,

   CAST(pg.value as VARCHAR) as VALUE,
    s.SURVEY_NAME_ID_SK,
    q.SURVEY_QUESTION_ID_SK,
    to_number(replace(t.rec_date, '-', '')) as datekey,
    s.DATA_SOURCE_NAME,
    pg.numeric_value,

    case when t.dis_date is null then -1 else to_number(replace(t.dis_date, '-', '')) end as dis_datekey,
    null as sentiment,

    (select D.SERVICE_AREA_NAME from {{ source("helix_analytics_de_proj_cdw", "DIM_FACILITY_CAREUNIT") }} D where NATIVE_SERVICE_AREA_ID = '10'
        and IS_SERVICE_AREA_YN = 'Y') as SERVICE_AREA_NAME,

    q.domain

    from {{ ref("helix_stg_daily_epic_stg_clarity_pg_survey_temp") }} t

    join {{ source("helix_analytics_de_proj_raw_ganey","RAW_PG_RESPONSE_ANALYSIS") }} pg 
  on pg.survey_id=t.survey_id

    LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_SURVEY_QUESTION") }} q 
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
    END AS edw_patientid

    ,CASE 
        WHEN t.encno IS NULL AND t.acctno IS NULL THEN -1
        WHEN t.edw_enc_inpatientid IS NOT NULL THEN t.edw_enc_inpatientid
        WHEN t.edw_acct_inpatientid IS NOT NULL 
            AND TO_NUMBER(SUBSTR(t.acctno, POSITION('-' IN t.acctno) + 1, LENGTH(t.acctno))) = 1 
            THEN t.edw_acct_inpatientid
        WHEN t.edw_acct_inpatientid IS NOT NULL 
            AND TO_NUMBER(SUBSTR(t.acctno, POSITION('-' IN t.acctno) + 1, LENGTH(t.acctno))) > 1 
            THEN -2
        ELSE 0 
    END AS edw_enc_inpatientid ,

    CAST(pg.PATIENTLEVELDATA_DEMOGRAPHICS_VALUE AS VARCHAR) as value,
    s.SURVEY_NAME_ID_SK,
    q.SURVEY_QUESTION_ID_SK,
    to_number(replace(t.rec_date, '-', '')) as datekey,
    s.DATA_SOURCE_NAME,
    pg.numeric_value,

    case when t.dis_date is null then -1 else to_number(replace(t.dis_date, '-', '')) end as dis_datekey,
    null as sentiment,

    (select D.SERVICE_AREA_NAME from {{ source("helix_analytics_de_proj_cdw", "DIM_FACILITY_CAREUNIT") }} D where NATIVE_SERVICE_AREA_ID = '10'
        and IS_SERVICE_AREA_YN = 'Y') as SERVICE_AREA_NAME,

    q.domain

    from {{ ref("helix_stg_daily_epic_stg_clarity_pg_survey_temp") }} t
	

    join {{ source("helix_analytics_de_proj_raw_ganey","RAW_PG_RESPONSE_DEMOGRAPHICS") }} pg 
  on pg.survey_id=t.survey_id

    left join {{ source("helix_analytics_de_proj_cdw", "DIM_SURVEY_QUESTION") }} q 
    on q.CODE_NAME = pg.PATIENTLEVELDATA_DEMOGRAPHICS_VARNAME 
    and q.service = t.survey_service

    left join {{ source("helix_analytics_de_proj_cdw", "DIM_SURVEY_NAME") }} s 
    on s.survey_type = '{{ var('fact_survey_answer')['SurveyType'] }}' 
    and s.SURVEY_name = '{{ var('fact_survey_answer')['SurveyName_Demo'] }}'
    and s.DATA_SOURCE_NAME = '{{ var('fact_survey_answer')['SourceInpatient'] }}'

    union


    select t.survey_id, 
    t.LAST_MODIFIED_DATE,
    CASE 
        WHEN t.medrec IS NULL THEN -1
        WHEN LENGTH(REPLACE(t.medrec, ' ', '')) < 8 THEN -1
        WHEN t.edw_patientid IS NULL THEN 0
        ELSE t.edw_patientid
    END AS edw_patientid

    ,CASE 
        WHEN t.encno IS NULL AND t.acctno IS NULL THEN -1
        WHEN t.edw_enc_inpatientid IS NOT NULL THEN t.edw_enc_inpatientid
        WHEN t.edw_acct_inpatientid IS NOT NULL 
            AND TO_NUMBER(SUBSTR(t.acctno, POSITION('-' IN t.acctno) + 1, LENGTH(t.acctno))) = 1 
            THEN t.edw_acct_inpatientid
        WHEN t.edw_acct_inpatientid IS NOT NULL 
            AND TO_NUMBER(SUBSTR(t.acctno, POSITION('-' IN t.acctno) + 1, LENGTH(t.acctno))) > 1 
            THEN -2
        ELSE 0 
    END AS edw_enc_inpatientid ,

    CAST(pg.value as VARCHAR) as VALUE,
    s.SURVEY_NAME_ID_SK,
    q.SURVEY_QUESTION_ID_SK,
    to_number(replace(t.rec_date, '-', '')) as datekey,
    s.DATA_SOURCE_NAME,
    pg.numeric_value,

    case when t.dis_date is null then -1 else to_number(replace(t.dis_date, '-', '')) end as dis_datekey,
    null as sentiment,

    (select D.SERVICE_AREA_NAME from {{ source("helix_analytics_de_proj_cdw", "DIM_FACILITY_CAREUNIT") }} D where NATIVE_SERVICE_AREA_ID = '10'
        and IS_SERVICE_AREA_YN = 'Y') as SERVICE_AREA_NAME,

    q.domain

    from {{ ref("helix_stg_daily_epic_stg_clarity_pg_survey_temp") }} t
	join  {{ source("helix_analytics_de_proj_raw_ganey","RAW_PG_RESPONSE_HCAHPS") }} pg 
	on pg.survey_id=t.survey_id

    left join {{ source("helix_analytics_de_proj_cdw", "DIM_SURVEY_QUESTION") }} q 
        on q.CODE_NAME = pg.varname 
        and q.service = t.survey_service

    left join {{ source("helix_analytics_de_proj_cdw", "DIM_SURVEY_NAME") }} s 
        on s.survey_type = '{{ var('fact_survey_answer')['SurveyType'] }}' 
        and s.SURVEY_name = '{{ var('fact_survey_answer')['SurveyName_HCAHPS'] }}'
        and s.DATA_SOURCE_NAME = '{{ var('fact_survey_answer')['SourceInpatient'] }}'

    union


select t.survey_id, 
    t.LAST_MODIFIED_DATE,
    CASE 
        WHEN t.medrec IS NULL THEN -1
        WHEN LENGTH(REPLACE(t.medrec, ' ', '')) < 8 THEN -1
        WHEN t.edw_patientid IS NULL THEN 0
        ELSE t.edw_patientid
    END AS edw_patientid

    ,CASE 
        WHEN t.encno IS NULL AND t.acctno IS NULL THEN -1
        WHEN t.edw_enc_inpatientid IS NOT NULL THEN t.edw_enc_inpatientid
        WHEN t.edw_acct_inpatientid IS NOT NULL 
            AND TO_NUMBER(SUBSTR(t.acctno, POSITION('-' IN t.acctno) + 1, LENGTH(t.acctno))) = 1 
            THEN t.edw_acct_inpatientid
        WHEN t.edw_acct_inpatientid IS NOT NULL 
            AND TO_NUMBER(SUBSTR(t.acctno, POSITION('-' IN t.acctno) + 1, LENGTH(t.acctno))) > 1 
            THEN -2
        ELSE 0 
    END AS edw_enc_inpatientid ,

    CAST(pg.value as VARCHAR) as VALUE,
    s.SURVEY_NAME_ID_SK,
    q.SURVEY_QUESTION_ID_SK,
    to_number(replace(t.rec_date, '-', '')) as datekey,
    s.DATA_SOURCE_NAME,
    pg.numeric_value,

    case when t.dis_date is null then -1 else to_number(replace(t.dis_date, '-', '')) end as dis_datekey,
    null as sentiment,

    (select D.SERVICE_AREA_NAME from {{ source("helix_analytics_de_proj_cdw", "DIM_FACILITY_CAREUNIT") }} D where NATIVE_SERVICE_AREA_ID = '10'
        and IS_SERVICE_AREA_YN = 'Y') as SERVICE_AREA_NAME,

    q.domain

    from {{ ref("helix_stg_daily_epic_stg_clarity_pg_survey_temp") }} t
	join {{ source("helix_analytics_de_proj_raw_ganey","RAW_PG_RESPONSE_COMMENTS") }} pg 
    on pg.survey_id=t.survey_id

    left join {{ source("helix_analytics_de_proj_cdw", "DIM_SURVEY_QUESTION") }} q
        on q.CODE_NAME = pg.varname 
        and q.service = t.survey_service
    left join {{ source("helix_analytics_de_proj_cdw", "DIM_SURVEY_NAME") }} s 
        on s.survey_type = '{{ var('fact_survey_answer')['SurveyType'] }}' 
        and s.SURVEY_name ='{{ var('fact_survey_answer')['SurveyName_Comments'] }}'
        and s.DATA_SOURCE_NAME = '{{ var('fact_survey_answer')['SourceInpatient'] }}'
)

        		
SELECT 
 
	  COALESCE(
            (SELECT MAX(SURVEY_ANSWER_ID)
            FROM  {{this}}), 0)
     + ROW_NUMBER() OVER (ORDER BY Survey_id) AS SURVEY_ANSWER_ID,
	 
	 
    CTE.VALUE AS RESPONSE,
    CASE
    WHEN LOWER(CTE.value) IN ('always', 'definitely yes', 'strongly agree', 'fair') THEN 4
    WHEN LOWER(CTE.value) IN ('usually', 'another facility', 'another health facility', 'probably yes', 'agree', 'good') THEN 3
    WHEN LOWER(CTE.value) IN ('sometimes', 'another home', 'someone else""s home', 'probably no', 'disagree', 'very good') THEN 2
    WHEN LOWER(CTE.value) IN ('never', 'yes', 'own home', 'definitely no', 'stronglydisagree', 'strongly disagree', 'strongly disagre', 'excellent', '1') THEN 1
    WHEN LOWER(CTE.value) IN ('no', '0-worst possible') THEN 0
    WHEN LOWER(CTE.value) IN ('poor') THEN 5
    WHEN LOWER(CTE.value) IN ('10-best possible') THEN 10
    WHEN LOWER(CTE.value) IN ('2') THEN 2
    WHEN LOWER(CTE.value) IN ('3') THEN 3
    WHEN LOWER(CTE.value) IN ('4') THEN 4
    WHEN LOWER(CTE.value) IN ('5') THEN 5
    WHEN LOWER(CTE.value) IN ('6') THEN 6
    WHEN LOWER(CTE.value) IN ('7') THEN 7
    WHEN LOWER(CTE.value) IN ('8') THEN 8
    WHEN LOWER(CTE.value) IN ('9') THEN 9
    ELSE NUMERIC_VALUE
END AS NUMERIC_RESPONSE,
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
    CASE
    WHEN CTE.DOMAIN IN (
        'OVERALL RATING (9-10) OF HOSPITAL',
        'QUIETNESS AND CLEANLINESS',
        'CARE TRANSITION',
        'RECOMMEND HOSPITAL',
        'COMMUNICATION WITH NURSES',
        'COMMUNICATION WITH DOCTORS',
        'RESPONSIVENESS OF HOSPITAL STAFF',
        'COMMUNICATION ABOUT MEDICINE',
        'DISCHARGE INFORMATION'
    )
    AND LOWER(CTE.VALUE) IN (
        'always','definitely yes','yes','strongly agree','9','10-best possible'
    )
    THEN 'Top Box'

    WHEN CTE.DOMAIN IN (
        'OVERALL RATING (9-10) OF HOSPITAL',
        'QUIETNESS AND CLEANLINESS',
        'CARE TRANSITION',
        'RECOMMEND HOSPITAL',
        'COMMUNICATION WITH NURSES',
        'COMMUNICATION WITH DOCTORS',
        'RESPONSIVENESS OF HOSPITAL STAFF',
        'COMMUNICATION ABOUT MEDICINE'
    )
    AND LOWER(CTE.VALUE) IN (
        'usually','agree','probably yes','7','8'
    )
    THEN 'Middle Box'

    WHEN CTE.DOMAIN IN (
        'OVERALL RATING (9-10) OF HOSPITAL',
        'QUIETNESS AND CLEANLINESS',
        'CARE TRANSITION',
        'RECOMMEND HOSPITAL',
        'COMMUNICATION WITH NURSES',
        'COMMUNICATION WITH DOCTORS',
        'RESPONSIVENESS OF HOSPITAL STAFF',
        'COMMUNICATION ABOUT MEDICINE',
        'DISCHARGE INFORMATION'
    )
    AND LOWER(CTE.VALUE) IN (
        'sometimes','never','no',
        '6','5','4','3','2','1','0-worst possible',
        'definitely no','probably no','stronglydisagree',
        'strongly disagree','strongly disagre','disagree'
    )
    THEN 'Bottom Box'
    ELSE NULL
END AS RESPONSE_BOX,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE
    

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        