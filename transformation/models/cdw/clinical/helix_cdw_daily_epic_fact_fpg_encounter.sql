
--Model to load incremental data from FACT_FPG_ENCOUNTER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_FPG_ENCOUNTER',
    unique_key=['FPG_ENCOUNTER_ID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw', 'FACT_ENCOUNTER'),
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

WITH FACT_APPT AS (
    SELECT DISTINCT NATIVE_APPOINTMENT_ID AS NATIVE_APPOINTMENT_ID, APPOINTMENT_CREATED_TIMESTAMP FROM {{ source('helix_analytics_de_proj_cdw', 'FACT_APPOINTMENT') }}
    WHERE DATA_SOURCE_NAME='EPIC' AND APPOINTMENT_CREATED_TIMESTAMP IS NOT NULL
),

DIM_VISIT_GROUPER AS(
    SELECT GRP6.TITLE AS RPT_GRP_NAME, PRC.PRC_NAME AS PROCEDURE_NAME, PRC.PRC_ID 
        FROM  {{ source('helix_analytics_de_proj_raw', 'RAW_CLARITY_PRC') }} PRC INNER JOIN {{ source('helix_analytics_de_proj_raw', 'RAW_ZC_PRC_RPT_GRP_6') }} GRP6
        ON PRC.RPT_GRP_SIX_C = GRP6.RPT_GRP_SIX_C
)

SELECT 
    ENC.ENCOUNTER_ID_SK AS FPG_ENCOUNTER_ID,
    ENC.PAT_ENC_CSN_ID AS NATIVE_ENCOUNTER_ID,
    ENC.VISIT_PROVIDER_ID AS PROVIDER_ID,
    ENC.DEPARTMENT_ID AS DEPARTMENT_ID,
    ENC.PATIENT_ID AS PATIENT_ID,
    FACT_APPT.APPOINTMENT_CREATED_TIMESTAMP AS APPOINTMENT_MADE_DATETIME,
    ENC.APPT_TIME AS APPOINTMENT_DATETIME,
    ENC.APPT_CANCEL_DATE AS APPOINTMENT_CANCELELLED_DATETIME,
    STG_ZC_APPT_STATUS.NAME AS APPOINTMENT_STATUS,
    '1' AS TOTAL_FPG_ENCOUNTERS,
    IFF(
        ENC.ENC_TYPE_C <>  '3' 
        AND ENC.APPT_STATUS_C in (2, 6, 7) ,1,0) AS TOTAL_COMPLETED_ENCOUNTERS,

    IFF(
        ENC.ENC_TYPE_C <>'3' 
        AND (ENC.APPT_STATUS_C in (3,4,5) ) 
        AND (ENC.APPT_TIME) IS NOT NULL
        AND upper(DIM_VISIT_GROUPER.RPT_GRP_NAME) = 'NEW VISIT',1,0) AS LOST_PATIENT,
    
    IFF(
        ENC.ENC_TYPE_C <>'3'
        AND ENC.APPT_STATUS_C IN (2,6,7)
        AND upper(DIM_VISIT_GROUPER.RPT_GRP_NAME) = 'NEW VISIT',1,0) AS NEW_PATIENT,

    IFF(
        (ENC.APPT_TIME) IS NOT NULL
        AND ENC.ENC_TYPE_C <> '3' AND ENC.APPT_STATUS_C = 4, 1,0) AS NO_SHOW,

    IFF(
        ENC.ENC_TYPE_C  <>  '3' AND ENC.APPT_STATUS_C = 3 
        AND ENC.APPT_TIME IS NOT NULL AND ENC.APPT_CANCEL_DATE IS NOT NULL
        AND DATEDIFF('day',DATE_TRUNC('day', ENC.APPT_TIME), DATE_TRUNC('day',ENC.APPT_CANCEL_DATE) ) IN (0,1,2),
        1,0) AS LATE_CANCELLATION,

    IFF(
        ENC.ENC_TYPE_C <>'3' AND ENC.APPT_STATUS_C in (2,6,7)
        AND upper(DIM_VISIT_GROUPER.RPT_GRP_NAME) = 'NEW VISIT',
        
        IFF( 
        (ENC.APPT_TIME) IS NOT NULL AND (ENC.APPT_MADE_DATE) IS NOT NULL 
        AND ENC.APPT_MADE_DATE < ENC.APPT_TIME, 
        DATEDIFF('day',DATE_TRUNC('day',ENC.APPT_TIME), DATE_TRUNC('day',ENC.APPT_MADE_DATE)),null)
        
        , null) AS APPOINTMENT_LAG_TIME,

    IFF(
        ENC.ENC_TYPE_C <> '3' AND ENC.APPT_STATUS_C = 3  AND ENC.CANCEL_REASON_C = 2  
        AND ENC.APPT_TIME IS NOT NULL AND ENC.APPT_CANCEL_DATE IS NOT NULL
        AND DATEDIFF('day', DATE_TRUNC('day',ENC.APPT_TIME), DATE_TRUNC('day',ENC.APPT_CANCEL_DATE))<= 60 ,1,0) AS APPOINTMENT_BUMP,

    IFF(
        ENC.ENC_TYPE_C <> '3' AND (ENC.APPT_STATUS_C IN (3,4)) AND (ENC.APPT_TIME) IS NOT NULL 
        AND  ENC.APPT_TIME = ENC.APPT_CANCEL_DATE ,1,0) AS CANCEL_SAME_DAY,


    DIM_VISIT_GROUPER.RPT_GRP_NAME AS FPG_VISIT_CATEGORY,
    DIM_VISIT_GROUPER.PROCEDURE_NAME AS FPG_VISIT_TYPE,
    RPTGRP.DEPARTMENTRPTGROUPNAME AS CLINICAL_DEPARTMENT,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source('helix_analytics_de_proj_cdw', 'FACT_ENCOUNTER') }} ENC 

    JOIN (select distinct NATIVE_PROVIDER_ID from  {{ source('helix_analytics_de_proj_cdw', 'FACT_FPG_CARTS_ALLOCATION') }}) PROV ON ENC.VISIT_PROVIDER_ID = PROV.NATIVE_PROVIDER_ID

    JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_DEPARTMENT') }} DEPT ON cast(ENC.DEPARTMENT_ID as varchar) = DEPT.NATIVE_DEPARTMENT_ID

    -- DIM_DEPARTMENT_REPORT_GROUP table is empty
    JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_DEPARTMENT_REPORT_GROUP') }} RPTGRP ON DEPT.NATIVE_DEPARTMENT_RPT_GROUP_MMG_ID  = RPTGRP.NATIVEDEPARTMENTRPTGROUPID

    LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'FACT_FPG_ENCOUNTER') }} FPG ON FPG.FPG_ENCOUNTER_ID = ENC.ENCOUNTER_ID_SK

    LEFT JOIN FACT_APPT ON cast(ENC.PAT_ENC_CSN_ID as varchar) = FACT_APPT.NATIVE_APPOINTMENT_ID

    LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_zc_appt_status') }}  STG_ZC_APPT_STATUS
    ON ENC.APPT_STATUS_C = STG_ZC_APPT_STATUS.APPT_STATUS_C
    LEFT JOIN DIM_VISIT_GROUPER ON DIM_VISIT_GROUPER.PRC_ID = ENC.APPT_PRC_ID 

    WHERE RPTGRP.DEPARTMENTRPTGROUPNAME ='FPG' AND ENC.ENC_TYPE_C NOT IN ('217','2515','2505','2506','60','92','91','90','2100001001','105','2507','201','71','111','61','98','2529','3')
    AND ENC.SERVICE_AREA_ID = 10 AND TO_CHAR(ENC.APPT_TIME, 'YYYYMM')  >= '202307' AND TO_CHAR(ENC.APPT_TIME, 'YYYYMM') <= '202507'

{% if is_incremental() %}
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

