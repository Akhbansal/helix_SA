
--Model to load incremental data from FACT_CANCER_TIMELINE_EVENT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_CANCER_TIMELINE_EVENT',
    unique_key=['PAT_CANCER_COHORT_ID','EVENT_DESCRIPTION','EVENT_CATEGORY'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw', 'DIM_PATIENT'),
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
-- CTE1
WITH CTE1 AS ( --works
SELECT
PAT_CANCER_COHORT_ID_SK, MRN, DAY_ZERO_DATE,  PAT_KEY ,
             CASE_TYPE, CONTACT_DATE, RAD_DATEKEY, VISIT_TYPE, EVENT_CATEGORY, EVENT_DESCRIPTION, EVENT_END_DTTM,
             EVENT_DURATION, SECOND_EVENT_DURATION,
             ERVISITID, TRIAGED,
             KEY_START, KEY_TABLE_START, KEY_END, KEY_TABLE_END,
             EVENT_IDENTIFIER, EVENT_IDENTIFIER_DESC, SECOND_EVENT_IDENTIFIER, SECOND_EVENT_IDENTIFIER_DESC,
             CANCER_INTRDSCPLNRY_TEAM_DESC,
             ORDERING_DEPT, PERFORMING_LAB, SOURCE_TEST_REQUEST, PROV_ID, PAYOR_ID,
             CANCER_OCCRRNC_TYPE_DESC, ACTIVE_CANCER_FLAG, OVRLPPNG_CANCER_FLAG,
             SECOND_EVENT_START_DATE_TIME, SECOND_EVENT_END_DATE_TIME, LAST_MODIFIED_DATE
          from (select cc.pat_cancer_cohort_id_sk, pat.mrn, cc.day_zero_date, cc.patient_id AS PAT_KEY,
                         cc.case_type,
                         d.contact_date, g.date_key AS rad_datekey, d.visit_type,
                         'RADIATION ONCOLOGY' AS event_category,
                         'RAD ONC TREATMENT DATE TO ER ADMISSION AND LOS' AS EVENT_DESCRIPTION,
                         gg.triaged  AS event_end_dttm,
                         round(DATEDIFF('day', d.contact_date, (CAST(gg.triaged AS DATE))) * 1440) AS event_duration, 
                         round(DATEDIFF('day', (CAST(gg.discharged AS DATE)), (CAST(gg.triaged AS DATE))) * 1440)  AS second_event_duration,  
                         gg.NATIVE_ER_VISIT_ID AS ervisitid, gg.triaged,
                         d.CANCER_RADIATION_ONCOLOGY_TREATMENT_ID AS key_start, 'CDW_CLINICAL.FACT_CANCER_MED_RAD_TREATMENT' AS key_table_start, --??
                         d.CANCER_RADIATION_ONCOLOGY_TREATMENT_ID AS key_end, 'CDW_CLINICAL.FACT_CANCER_MED_RAD_TREATMENT' AS key_table_end,--??
                         d.patient_encounter_csn_id AS event_identifier,  'CSN' AS event_identifier_desc,
                         gg.NATIVE_ER_VISIT_ID AS second_event_identifier, 'ERVISITID' AS second_event_identifier_desc,
                         h.CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION AS cancer_intrdscplnry_team_desc,
                         cc.ordering_department as ordering_dept, cc.performing_lab,  cc.source_test_request  , d.prov_id, d.payor_id,
                         i.CANCER_OCCURRENCE_TYPE_DESCRIPTION as cancer_occrrnc_type_desc, cc.active_cancer_flag, cc.OVERLAPPING_CANCER_FLAG as OVRLPPNG_CANCER_FLAG,
                         gg.triaged AS second_event_start_date_time, 
                         gg.discharged AS second_event_end_date_time, 
                         row_number() OVER (partition by pat.mrn  order by d.contact_date desc) as seq,
                         pat.LAST_MODIFIED_DATE
                    from {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
                    join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat
                        on cast(cc.patient_id as varchar) = CAST(pat.native_patient_id AS VARCHAR)
                    join {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_MED_RAD_TREATMENT')}} d
                        on pat.mrn = d.patient_mrn_id
                    join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} g
                        on DATE_TRUNC('DAY', contact_date) = g.ACTUAL_DATE
                    left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_INTERDISCIPLINARY_TEAM')}} h
                        on cc.CANCER_INTERDISCIPLINARY_TEAM_ID = h.CANCER_INTERDISCIPLINARY_TEAM_ID_SK 
                    left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_OCCURRENCE_TYPE')}} i
                        on cc.CANCER_OCCURRENCE_TYPE_ID = i.CANCER_OCCURRENCE_TYPE_ID_SK 
                    join {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER')}} gg
                        on pat.native_patient_id = gg.native_patient_id
                        and gg.triaged >= d.contact_date
                        and gg.triaged <= d.contact_date+30 
                    where d.contact_date >= cc.day_zero_date
                    and d.contact_date >= to_date('{{ var('fact_cancer_timeline_event')['cllctn_date'] }}','dd-mon-yy') 
                    and upper(d.visit_type) in {{ var('fact_cancer_timeline_event')['visit_type'] }}
                    and cc.CANCER_INTERDISCIPLINARY_TEAM_ID not in {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}
                    and gg.er_disposition_description not in ('Inpatient Admission')
       ) where seq = 1),

rad as ( 
    select cc.pat_cancer_cohort_id_sk,
pat.mrn,
replace(replace(prc.procedure_category_id,'IMG'),'ORDERABLES') || ' - ' || prc.procedure_name as event_desc,
cc.day_zero_date,
rad.order_placed_datetime as order_placed_dttm,
ordte.date_key as order_datekey,
rad.finalizing_datetime as finalizing_dttm,
fdte.date_key as finalizing_datekey, 
            rad.exam_end_datetime as exam_end_dttm,
            rad.exam_end_datetime as exam_end_date_key, 
ROUND(DATEDIFF('minute',rad.ORDER_PLACED_DATETIME , rad.finalizing_datetime)) as event_duration,
rad.pat_id as pat_key,
rad.order_id,
prc.procedure_category_id as category,
rad.order_sk,
rad.accession_numerator AS event_identifier,
'ACCESSION NUMBER' AS event_identifier_desc
from {{ source('helix_analytics_de_proj_cdw','FACT_IMAGE_STUDY')}} rad
join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat on cast(rad.pat_id as varchar) = cast(pat.native_patient_id as varchar)
join {{ source('helix_analytics_de_proj_cdw','DIM_PROCEDURE')}} prc on cast(rad.procedure_id as varchar) = cast(prc.native_procedure_id as varchar)
join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} fdte on rad.finalizing_datetime = fdte.actual_date
join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} ordte on rad.ORDER_PLACED_DATETIME = ordte.actual_date
join {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc on pat.native_patient_id = cast(cc.patient_id as varchar)
join {{ source('helix_analytics_de_proj_cdw','FACT_APPOINTMENT')}} app  on cast(rad.performing_csn_id as varchar) = cast(app.native_appointment_id as varchar)
    and app.native_appt_status_id = '{{ var('fact_cancer_timeline_event')['apptstatusid'] }}' --completed
where replace(replace(prc.procedure_category_id,'IMG'),'ORDERABLES')   in  {{ var('fact_cancer_timeline_event')['rad_col_category'] }}
and rad.finalizing_datetime >=to_date('{{ var('fact_cancer_timeline_event')['rad_final_date'] }}','dd-mon-yy')
and  upper(prc.procedure_name) not like '%OUTSIDE%REF%'
and rad.order_placed_datetime between dateadd('DAY', -30, cast(cc.day_zero_date as date))
    and dateadd('DAY', 60, cast(cc.day_zero_date as date))
),
CTE2 AS (
   select
   PAT_CANCER_COHORT_ID_SK,
   MRN,   
   CASE_NAME, --
   DAY_ZERO_DATE,
   PAT_KEY,
   CC_COLLECTION_DATE, 
   DATEKEY,
   SPCMN_PRTCL,    
   ORDER_PLACED_DTTM,
   ORDER_DATEKEY,
   FINALIZING_DTTM,
   FINALIZING_DATEKEY,
   EXAM_END_DTTM, --
   EXAM_END_DATE_KEY, --
   EVENT_DURATION_COLL_ORDER,
   EVENT_DURATION_ORDER_FINAL,
   EVENT_DURATION_COLL_FINAL,
   EVENT_DURATION_EXAM_END_FINAL,
   CATEGORY,
EVENT_CATEGORY,
   EVENT_DESC_COLL_ORD,
   EVENT_DESC_ORD_FINAL,
   EVENT_DESC_COLL_FINAL,
EVENT_DESC_EXAM_END_FINAL,
   KEY_START_COLL,
   KEY_TABLE_START_COLL,   
   KEY_END_ORDER,
   KEY_END_TABLE_ORDER,
   KEY_START_ORDER,
   KEY_START_TABLE_ORDER,
   KEY_END_FINAL,
   KEY_END_TABLE_FINAL,    
  KEY_START_COLL2,
  KEY_TABLE_START_COLL2,    
  KEY_END_FINAL2,
  KEY_END_TABLE_FINAL2,
  KEY_START_EXAM_END,
   KEY_START_TABLE_EXAM_END,
   KEY_END_EXAM_END,
   KEY_END_TABLE_EXAM_END,
   EVENT_IDENTIFIER,
  EVENT_IDENTIFIER_DESC,
  CANCER_INTRDSCPLNRY_TEAM_DESC,
      ORDERING_DEPT,
 PERFORMING_LAB,
 SOURCE_TEST_REQUEST,
 PATH_ORDER_AUTH_PROV_KEY,
 PATH_ORDER_PAYOR_KEY,
 CANCER_OCCRRNC_TYPE_DESC,
     ACTIVE_CANCER_FLAG,
 OVRLPPNG_CANCER_FLAG,
 LAST_MODIFIED_DATE
   from (
   select
   distinct
   cc.pat_cancer_cohort_id_sk,
   pat.mrn, cc.case_name, cc.day_zero_date, cc.patient_id as pat_key,
     cc.SPECIMEN_PROTOCOL as SPCMN_PRTCL,
     cc.collection_date as cc_collection_date,  f.date_key as datekey, 
     e.order_placed_dttm, e.order_datekey, e.finalizing_dttm,
     e.finalizing_datekey,
     e.exam_end_dttm, e.exam_end_date_key,

     ROUND(DATEDIFF('minute',e.order_placed_dttm , cc.collection_date), 0) as event_duration_coll_order, 
     ROUND(DATEDIFF('minute',e.finalizing_dttm , e.order_placed_dttm), 0) as event_duration_order_final,
     ROUND(DATEDIFF('minute',e.finalizing_dttm, cc.collection_date), 0) as event_duration_coll_final, 
     ROUND(DATEDIFF('minute',e.finalizing_dttm , e.exam_end_dttm), 0) as event_duration_exam_end_final, --8/16/24 LA ADDED US 
e.category, 
'RADIOLOGY' AS event_category,
     'PATHOLOGY COLLECTION DATE AND RADIOLOGY ORDER PLACED DATE' AS event_desc_coll_ord,
     'RADIOLOGY ORDER PLACED DATE AND RADIOLOGY ORDER FINALIZED DATE' AS event_desc_ord_final,
     'PATHOLOGY COLLECTION DATE AND RADIOLOGY ORDER FINALIZED DATE' AS event_desc_coll_final,
     'RADIOLOGY ORDER COMPLETED DATE AND RADIOLOGY ORDER FINALIZED DATE' AS event_desc_exam_end_final,
     cc.pat_cancer_cohort_id_sk AS key_start_coll,
'CDW_CLINICAL.FACT_PATIENT_CANCER_COHORT' AS key_table_start_coll, --??   
     e.order_sk AS key_end_order, 'CDW_CLINICAL.FACT_IMAGE_STUDY' AS key_end_table_order,
     e.order_sk AS key_start_order, 'CDW_CLINICAL.FACT_IMAGE_STUDY' AS key_start_table_order,    
     e.order_sk AS key_end_final, 'CDW_CLINICAL.FACT_IMAGE_STUDY' AS key_end_table_final,    
     cc.pat_cancer_cohort_id_sk AS key_start_coll2, 'CDW_CLINICAL.FACT_PATIENT_CANCER_COHORT' AS key_table_start_coll2,    
     e.order_sk AS key_end_final2, 'CDW_CLINICAL.FACT_IMAGE_STUDY' AS key_end_table_final2,    
e.order_sk AS key_start_exam_end, 'CDW_CLINICAL.FACT_IMAGE_STUDY' AS key_start_table_exam_end,    --8/16/24 LA ADDED US 
e.order_sk AS key_end_exam_end, 'CDW_CLINICAL.FACT_IMAGE_STUDY' AS key_end_table_exam_end,     --8/16/24 LA ADDED US 
     e.event_identifier, e.event_identifier_desc,
     g.CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION as cancer_intrdscplnry_team_desc,
      cc.ordering_department as ordering_dept,
 cc.performing_lab,
 cc.source_test_request,
 cc.PATH_ORDER_AUTH_PROVIDER_ID as path_order_auth_prov_key,
 cc.PATH_ORDER_PAYOR_ID as path_order_payor_key,
 h.CANCER_OCCURRENCE_TYPE_DESCRIPTION as cancer_occrrnc_type_desc,
     cc.active_cancer_flag,
 cc.OVERLAPPING_CANCER_FLAG as ovrlppng_cancer_flag,
 pat.LAST_MODIFIED_DATE
from
{{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat on cast(cc.patient_id as varchar) = pat.native_patient_id
join rad e    on cc.pat_cancer_cohort_id_sk = e.PAT_CANCER_COHORT_ID_SK
join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} f    on DATE_TRUNC('DAY', cc.collection_date) = f.ACTUAL_DATE
left join   {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_INTERDISCIPLINARY_TEAM')}} g    on cc.CANCER_INTERDISCIPLINARY_TEAM_ID = g.CANCER_INTERDISCIPLINARY_TEAM_ID_SK 
left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_OCCURRENCE_TYPE')}} h    on cc.CANCER_OCCURRENCE_TYPE_ID = h.CANCER_OCCURRENCE_TYPE_ID_SK 
where
e.order_placed_dttm >= cc.collection_date
and  cc.collection_date>=to_date('{{ var('fact_cancer_timeline_event')['rad_final_date'] }}','dd-mon-yy')
and e.finalizing_dttm >=to_date('{{ var('fact_cancer_timeline_event')['rad_final_date'] }}','dd-mon-yy')
and cc.CANCER_INTERDISCIPLINARY_TEAM_ID not in {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}
and (UPPER(cc.SPECIMEN_PROTOCOL) NOT like '%OUTSIDE%CONSULT%'
      or UPPER(cc.SPECIMEN_PROTOCOL) NOT like '%OUTSIDE%SLIDE%')
   )),


now AS (
    SELECT
        cc.case_name,
        cc.pat_cancer_cohort_id_sk,
        pat.mrn,
        cc.day_zero_date,
        cc.patient_id as pat_key,
        cc.case_type,
        cc.order_datetime,
        f.date_key AS order_datekey,
        cc.day_zero_date AS first_verified_date,
        cc.day_zero_date AS first_verified_date_key,--doubt day_zero_date_key
        'PATHOLOGY'AS event_category,
        'PATHOLOGY ORDER PLACED AND FIRST FINAL VERIFIED' AS event_desc,
        ROUND(DATEDIFF('minute',cc.day_zero_date , cc.order_datetime), 0) as event_duration,
        cc.pat_cancer_cohort_id_sk AS key_start,
        'CDW_CLINICAL.FACT_PATIENT_CANCER_COHORT' AS key_table_start,
        cc.pat_cancer_cohort_id_sk AS key_end,
        'CDW_CLINICAL.FACT_PATIENT_CANCER_COHORT' AS key_table_end,
        g.CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION as cancer_intrdscplnry_team_desc,
       /*null stage_spcmn_prtcl,
cc.SPECIMEN_PROTOCOL cc_spcmn_prtcl,
*/
       cc.ORDERING_DEPARTMENT AS ordering_dept,
 cc.performing_lab,
 cc.source_test_request,
 cc.PATH_ORDER_AUTH_PROVIDER_ID as PATH_ORDER_AUTH_PROV_KEY,
 cc.PATH_ORDER_PAYOR_ID as PATH_ORDER_PAYOR_KEY,
 h.CANCER_OCCURRENCE_TYPE_DESCRIPTION as cancer_occrrnc_type_desc,
 cc.active_cancer_flag,
 cc.OVERLAPPING_CANCER_FLAG as ovrlppng_cancer_flag, pat.LAST_MODIFIED_DATE
    FROM
{{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
        JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}}    pat ON cast(cc.patient_id as varchar) = pat.native_patient_id  
        JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}}     f ON DATE_TRUNC('DAY', cc.order_datetime) = f.ACTUAL_DATE
left join   {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_INTERDISCIPLINARY_TEAM')}} g
        on cc.CANCER_INTERDISCIPLINARY_TEAM_ID =  g.CANCER_INTERDISCIPLINARY_TEAM_ID_SK 
left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_OCCURRENCE_TYPE')}} h
        on cc.CANCER_OCCURRENCE_TYPE_ID = h.CANCER_OCCURRENCE_TYPE_ID_SK 
    WHERE
            cc.day_zero_date >= TO_DATE('{{ var('fact_cancer_timeline_event')['cllctn_date'] }}', 'dd-mon-yy')--??
 
        AND cc.CANCER_INTERDISCIPLINARY_TEAM_ID NOT IN {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}
        AND ( upper(cc.SPECIMEN_PROTOCOL) NOT LIKE '%OUTSIDE%CONSULT%'
              OR upper(cc.SPECIMEN_PROTOCOL) NOT LIKE '%OUTSIDE%SLIDE%' )
        AND cc.order_datetime IS NOT NULL
),
CTE3 AS (
SELECT
    CASE_NAME,
    PAT_CANCER_COHORT_ID_SK,
    MRN,
    DAY_ZERO_DATE,
    
    PAT_KEY,
    CASE_TYPE,
    ORDER_DATETIME,
    ORDER_DATEKEY,
    FIRST_VERIFIED_DATE,
 
    FIRST_VERIFIED_DATE_KEY,
    EVENT_CATEGORY,
    EVENT_DESC,
    EVENT_DURATION,
  
    KEY_START,
    KEY_TABLE_START,
    KEY_END,
    KEY_TABLE_END,
CANCER_INTRDSCPLNRY_TEAM_DESC,
         /*STAGE_SPCMN_PRTCL,
CC_SPCMN_PRTCL,
 */
         ORDERING_DEPT,
 PERFORMING_LAB,
 SOURCE_TEST_REQUEST,
PROVIDERID,
PAYORID,
 
         'BLANK' AS CANCER_OCCRRNC_TYPE_DESC,
 NULL AS ACTIVE_CANCER_FLAG,
 NULL AS OVRLPPNG_CANCER_FLAG,
 LAST_MODIFIED_DATE
FROM(
SELECT DISTINCT
    g.case_name,
    cc.pat_cancer_cohort_id_sk,
    pat.mrn,
    g.rslt_verified_date AS day_zero_date,
    cc.patient_id as pat_key,
    g.case_type,
    to_timestamp(g.order_datetime) as order_datetime,
    h.date_key AS order_datekey,
    g.rslt_verified_date AS first_verified_date,
    TO_DATE(f.date_key::STRING, 'YYYYMMDD') as first_verified_date_key,
    'PATHOLOGY' AS event_category,
    'PATHOLOGY ORDER PLACED AND FIRST FINAL VERIFIED' AS event_desc,
    ROUND(DATEDIFF('minute',g.rslt_verified_date ,to_timestamp(g.order_datetime)), 0) as event_duration,
    g.PSTV_PATHOLOGY_RESULT_ID  AS key_start,
    'STG_CLINICAL.STG_PSTV_PTHLGY_RSLT' AS key_table_start,
    g.PSTV_PATHOLOGY_RESULT_ID  AS key_end,
    'STG_CLINICAL.STG_PSTV_PTHLGY_RSLT' AS key_table_end,
       CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION as cancer_intrdscplnry_team_desc,
       /*g.spcmn_prtcl stage_spcmn_prtcl,
 cc.SPECIMEN_PROTOCOL cc_spcmn_prtcl,
*/
       g.ORDERING_DEPARTMENT AS ordering_dept,
 g.performing_lab,
 g.source_test_request,
  NULL AS providerid,
  NULL AS payorid,
 
       'BLANK' AS cancer_occrrnc_type_desc,
 null AS active_cancer_flag,
 null AS ovrlppng_cancer_flag,   
ROW_NUMBER() OVER(PARTITION BY g.case_name ORDER BY g.rslt_verified_date DESC)        AS seq,
pat.LAST_MODIFIED_DATE

FROM
         {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
    JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat ON CAST(cc.patient_id AS VARCHAR) = pat.native_patient_id
    JOIN {{ source('helix_analytics_de_proj_stg','STG_CLARITY_PSTV_PTHLGY_RSLT')}} g
    ON pat.native_patient_id = g.PATIENT_ID
    JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} h ON to_date(g.order_datetime) = h.ACTUAL_DATE
    JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} f ON DATE_TRUNC('DAY', g.rslt_verified_date) = f.ACTUAL_DATE
    left join   {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_INTERDISCIPLINARY_TEAM')}} l
    on CAST(cc.CANCER_INTERDISCIPLINARY_TEAM_ID AS VARCHAR) = CAST(l.CANCER_INTERDISCIPLINARY_TEAM_ID_SK AS VARCHAR)
WHERE
    cc.day_zero_date >= TO_DATE('{{ var('fact_cancer_timeline_event')['cllctn_date'] }}', 'dd-mon-yy')--??
    AND cc.CANCER_INTERDISCIPLINARY_TEAM_ID NOT IN {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}
    AND ( upper(g.SPECIMEN_PROTOCOL) NOT LIKE '%OUTSIDE%SLIDE%'
          OR upper(g.SPECIMEN_PROTOCOL) NOT LIKE '%OUTSIDE%CONSULT%' )
    AND ( upper(cc.SPECIMEN_PROTOCOL) NOT LIKE '%OUTSIDE%SLIDE%'
          OR upper(cc.SPECIMEN_PROTOCOL) NOT LIKE '%OUTSIDE%CONSULT%' )
    AND g.order_datetime IS NOT NULL
    AND g.rslt_verified_date > day_zero_date
    AND g.case_name NOT IN (
        SELECT
            case_name
        FROM 
now
)
    )
WHERE
    seq = 1   
UNION
SELECT
    case_name,
    PAT_CANCER_COHORT_ID_SK,
    mrn,
    day_zero_date,
    pat_key,
    case_type,
    order_datetime,
    order_datekey,
    first_verified_date,
    first_verified_date_key,
    event_category,
    event_desc,
    event_duration,
    key_start,
    key_table_start,
    key_end,
    key_table_end,
    cancer_intrdscplnry_team_desc,
ordering_dept,
 performing_lab,
 source_test_request,
 path_order_auth_prov_key as providerid,
 path_order_payor_key as payorid,
 cancer_occrrnc_type_desc,
active_cancer_flag,
 ovrlppng_cancer_flag,
 LAST_MODIFIED_DATE
from now),

ct as (
select
cc.pat_cancer_cohort_id_sk,
pat.mrn,
cc.day_zero_date,
cc.patient_id,
cc.case_type,
d.contact_date ct_contact_date ,
d.visit_type AS ct_visit_type
from
{{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat
on CAST(cc.patient_id AS VARCHAR) = pat.native_patient_id
join {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_MED_RAD_TREATMENT')}} d
on pat.mrn = d.patient_mrn_id
where
d.contact_date >= cc.day_zero_date
and d.contact_date >= to_date('{{ var('fact_cancer_timeline_event')['cllctn_date'] }}','dd-mon-yy')
and upper(d.visit_type) = 'CT SIMULATION'
and cc.CANCER_INTERDISCIPLINARY_TEAM_ID not in {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}  
order by pat.mrn
),
rad1 as (
select PAT_CANCER_COHORT_ID_SK,
 mrn,
 day_zero_date,
 
 pat_key ,
case_type,
 ct_contact_date,
 ct_datekey,
  ct_visit_type,
 contact_date,
 rad_datekey,
 visit_type,
event_category,
 event_desc,
 event_duration,
 key_start,
 key_table_start,
 key_end,
 key_table_end,
event_identifier,
 event_identifier_desc,
 cancer_intrdscplnry_team_desc,
 ordering_dept,
 performing_lab,
 source_test_request,
 path_order_auth_prov_key,
 path_order_payor_key,
 cancer_occrrnc_type_desc,
 active_cancer_flag,
 ovrlppng_cancer_flag,LAST_MODIFIED_DATE
from (select cc.pat_cancer_cohort_id_sk,
 pat.mrn,
 cc.day_zero_date,
cc.patient_id as pat_key,
cc.case_type,
 e.ct_contact_date,
 f.date_key as ct_datekey,
 e.ct_visit_type,
 d.contact_date,
 g.date_key AS rad_datekey,
 d.visit_type,
'RADIATION ONCOLOGY' AS event_category,
'RAD ONC COMPLETE CT SIMULATION AND FIRST COMPLETED RAD TREATMENT' AS event_desc,
ROUND(DATEDIFF('minute',d.contact_date ,ct_contact_date), 0) as event_duration,
d.CANCER_RADIATION_ONCOLOGY_TREATMENT_ID key_start,
 'CDW_CLINICAL.FACT_CANCER_MED_RAD_TREATMENT' AS key_table_start,
d.CANCER_RADIATION_ONCOLOGY_TREATMENT_ID key_end,
 'CDW_CLINICAL.FACT_CANCER_MED_RAD_TREATMENT' AS key_table_end,
d.patient_encounter_csn_id AS event_identifier,
 'CSN' AS event_identifier_desc,
h.CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION as cancer_intrdscplnry_team_desc,
 cc.ordering_department as ordering_dept,
 cc.performing_lab,
 cc.source_test_request,
 cc.PATH_ORDER_AUTH_PROVIDER_ID as path_order_auth_prov_key,
 cc.path_order_payor_id as path_order_payor_key,
 i.CANCER_OCCURRENCE_TYPE_DESCRIPTION as cancer_occrrnc_type_desc,
 cc.active_cancer_flag,
 cc.OVERLAPPING_CANCER_FLAG as ovrlppng_cancer_flag,
 row_number() OVER (partition by pat.mrn,
 e.ct_contact_date order by  d.contact_date asc) as seq,
 pat.LAST_MODIFIED_DATE
from
{{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat
on CAST(cc.patient_id AS VARCHAR) = pat.native_patient_id
join {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_MED_RAD_TREATMENT')}} d
on pat.mrn = d.patient_mrn_id
join ct e
on CAST(e.pat_cancer_cohort_id_sk AS VARCHAR) = CAST(cc.pat_cancer_cohort_id_sk AS VARCHAR)
join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} f
on DATE_TRUNC('DAY', e.ct_contact_date) = f.ACTUAL_DATE
join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} g
on DATE_TRUNC('DAY', d.contact_date) = g.ACTUAL_DATE
left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_INTERDISCIPLINARY_TEAM')}} h
on cc.CANCER_INTERDISCIPLINARY_TEAM_ID = h.CANCER_INTERDISCIPLINARY_TEAM_ID_SK
 left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_OCCURRENCE_TYPE')}} i
on cc.CANCER_OCCURRENCE_TYPE_ID = i.CANCER_OCCURRENCE_TYPE_ID_SK 
where d.contact_date >= cc.day_zero_date
and d.contact_date>= e.ct_contact_date --rad th after ct sim date
and d.contact_date >=  to_date('{{ var('fact_cancer_timeline_event')['cllctn_date'] }}','dd-mon-yy')
and upper(d.visit_type) in {{ var('fact_cancer_timeline_event')['visit_type'] }}
and cc.CANCER_INTERDISCIPLINARY_TEAM_ID not in {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}


) where seq = 1
)
,
 cnt as (
select count(*) ccnt,
 mrn,
 contact_date
from rad1
group by mrn,
 contact_date
),
CTE4 AS (
select
PAT_CANCER_COHORT_ID_SK,
MRN,
DAY_ZERO_DATE,

PAT_KEY ,
CASE_TYPE,
CT_CONTACT_DATE,
CT_DATEKEY ,
CT_VISIT_TYPE,
CONTACT_DATE,
RAD_DATEKEY,
VISIT_TYPE,
EVENT_CATEGORY,
EVENT_DESC,
EVENT_DURATION,
KEY_START,
KEY_TABLE_START,
KEY_END,
KEY_TABLE_END,
EVENT_IDENTIFIER,
EVENT_IDENTIFIER_DESC,
CANCER_INTRDSCPLNRY_TEAM_DESC,
 ORDERING_DEPT,
 PERFORMING_LAB,
 SOURCE_TEST_REQUEST,
 PATH_ORDER_AUTH_PROV_KEY,
 PATH_ORDER_PAYOR_KEY,
 CANCER_OCCRRNC_TYPE_DESC,
 ACTIVE_CANCER_FLAG,
 OVRLPPNG_CANCER_FLAG,
 LAST_MODIFIED_DATE
from
(select rad.pat_cancer_cohort_id_sk,
 rad.mrn,
 rad.day_zero_date,
rad.pat_key,
rad.case_type,
 rad.ct_contact_date,
rad.ct_datekey,
 rad.ct_visit_type,
 rad.contact_date,
 rad.rad_datekey,
 rad.visit_type,
rad.event_category,
 rad.event_desc,
 rad.event_duration,
 rad.key_start,
 rad.key_table_start,
rad.key_end,
 rad.key_table_end,
rad.event_identifier,
 rad.event_identifier_desc,
rad.cancer_intrdscplnry_team_desc,
 rad.ordering_dept,
 rad.performing_lab,
 rad.source_test_request,
 rad.path_order_auth_prov_key,
 rad.path_order_payor_key,
 rad.cancer_occrrnc_type_desc,
 rad.active_cancer_flag,
 rad.ovrlppng_cancer_flag,
row_number() OVER (partition by rad.mrn  order by  rad.ct_contact_date desc) as seq,
rad.LAST_MODIFIED_DATE
from
rad1 rad,
cnt
where rad.mrn = cnt.mrn
and rad.contact_date = cnt.contact_date
and cnt.ccnt > 1
) where seq = 1
union
select a.*
from rad1 a,
 cnt b
where a.mrn = b.mrn
and a.contact_date = b.contact_date
and b.ccnt = 1),


cc as
(select PAT_CANCER_COHORT_ID_SK, MRN, DAY_ZERO_DATE, END_DATE from
    (SELECT
rank() over (order by cc.pat_cancer_cohort_id_sk) as min_cch_key,cc.pat_cancer_cohort_id_sk, pat.MRN,cc.DAY_ZERO_DATE,cc.END_DATE
FROM {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat ON CAST(cc.patient_id AS VARCHAR) = pat.native_patient_id
    ) where min_cch_key = 1),
cc1 as --doubt
(select PAT_CANCER_COHORT_ID_SK, DAY_ZERO_DATE, END_DATE from
    (SELECT
dense_rank() OVER (partition by to_char(DAY_ZERO_DATE,'yyyy') order BY PAT_CANCER_COHORT_ID_SK,to_char(DAY_ZERO_DATE,'yyyy')) as min_cch_key,cc.pat_cancer_cohort_id_sk, pat.MRN,cc.DAY_ZERO_DATE,cc.END_DATE
FROM {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat ON CAST(cc.patient_id AS VARCHAR) = pat.native_patient_id
    ) where min_cch_key = 1),

CTE5 AS (
SELECT distinct
    cc.pat_cancer_cohort_id_sk, 'RADIATION ONCOLOGY' as EVENT_CATEGORY,
rad.PATIENT_MRN_ID AS MRN,
rad.VISIT_TYPE AS EVENT_DESC,
rad.CONTACT_DATE AS EVENT_START_DATE_TIME,
NULL AS EVENT_END_DATE_TIME,
NULL  AS EVENT_DURATION,
pat.native_patient_id AS PATIENT_KEY,
--rad.CANCER_RADIATION_ONCOLOGY_TREATMENT_ID AS KEY,
rad.BUCKETS as EVENT_SUB_CATEGORY,
rad.LAST_MODIFIED_DATE
FROM
{{ source('helix_analytics_de_proj_cdw','FACT_CANCER_MED_RAD_TREATMENT')}} rad
    ,{{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat
    , {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
WHERE
    rad.PATIENT_MRN_ID = pat.MRN and
rad.APPOINTMENT_STATUS = 'Completed'
-- AND rad.VISIT_ID = '575'
AND rad.CONTACT_DATE >= TO_DATE('{{ var('fact_cancer_timeline_event')['rad_onc_contact_date'] }}','mm/dd/yyyy')
    AND cc.DAY_ZERO_DATE <= rad.CONTACT_DATE
    AND cc.END_DATE > rad.CONTACT_DATE

UNION ALL
SELECT
cc.pat_cancer_cohort_id_sk, 'PATHOLOGY' as EVENT_CATEGORY,
pat.MRN, 'RESULT VERIFIED' as EVENT_DESC,
      cc.DAY_ZERO_DATE AS EVENT_START_DATE_TIME,
  NULL AS EVENT_END_DATE_TIME,
  NULL  AS EVENT_DURATION,
      cc.patient_id AS PATIENT_KEY,
--cc.pat_cancer_cohort_id_sk KEY,
cc.CASE_TYPE as EVENT_SUB_CATEGORY, pat.LAST_MODIFIED_DATE
FROM
{{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc,
{{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat
where cast(cc.patient_id as varchar) = pat.native_patient_id


UNION ALL
SELECT
cc.pat_cancer_cohort_id_sk, 'PATHOLOGY' as EVENT_CATEGORY,
pat.MRN, 'SPECIMEN COLLECTED' as EVENT_DESC,
      cc.DAY_ZERO_DATE AS EVENT_START_DATE_TIME,
  NULL AS EVENT_END_DATE_TIME,
  NULL  AS EVENT_DURATION,
      cc.patient_id AS PATIENT_KEY,
--cc.pat_cancer_cohort_id_sk KEY,
cc.CASE_TYPE as EVENT_SUB_CATEGORY, pat.LAST_MODIFIED_DATE
FROM
{{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc,
{{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat
where cast(cc.patient_id as varchar) = pat.native_patient_id

UNION ALL
SELECT
cc.pat_cancer_cohort_id_sk, 'PATHOLOGY' as EVENT_CATEGORY,
pat.MRN, 'LAB ORDER PLACED' as EVENT_DESC,
      cc.DAY_ZERO_DATE AS EVENT_START_DATE_TIME,
  NULL AS EVENT_END_DATE_TIME,
  NULL  AS EVENT_DURATION,
      cc.patient_id AS PATIENT_KEY,
--cc.pat_cancer_cohort_id_sk KEY,
cc.CASE_TYPE as EVENT_SUB_CATEGORY, pat.LAST_MODIFIED_DATE
FROM
{{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc,
{{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat
where cast(cc.patient_id as varchar) = pat.native_patient_id

UNION ALL
-- cc1 as --doubt
-- (select PAT_CANCER_COHORT_ID_SK, DAY_ZERO_DATE, END_DATE from
--     (SELECT
-- dense_rank() OVER (partition by to_char(DAY_ZERO_DATE,'yyyy') order BY PAT_CANCER_COHORT_ID_SK,to_char(DAY_ZERO_DATE,'yyyy')) as min_cch_key,cc.pat_cancer_cohort_id_sk, pat.MRN,cc.DAY_ZERO_DATE,cc.END_DATE
-- FROM {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
-- JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat ON cc.patient_id = pat.PATIENTID
--     ) where min_cch_key = 1)
SELECT
  cc1.pat_cancer_cohort_id_sk, 'RADIOLOGY' as EVENT_CATEGORY,
  pat.MRN,
  REPLACE(REPLACE(prc.procedure_category_id,'IMG'),'ORDERABLES') || ' - ' || prc.procedure_name AS EVENT_DESC,
  rad.ORDER_PLACED_DATETIME AS EVENT_START_DATE_TIME,  
  rad.FINALIZING_DATETIME AS EVENT_END_DATE_TIME,
  ROUND(DATEDIFF('minute',rad.FINALIZING_DATETIME ,rad.ORDER_PLACED_DATETIME), 0) as event_duration,
  rad.PAT_ID  AS PATIENT_KEY,
  --rad.ORDER_ID AS KEY,
prc.procedure_category_id as EVENT_SUB_CATEGORY, pat.LAST_MODIFIED_DATE
FROM
{{ source('helix_analytics_de_proj_cdw','FACT_IMAGE_STUDY')}} rad
        JOIN cc1 on cc1.DAY_ZERO_DATE <= rad.ORDER_PLACED_DATETIME AND cc1.END_DATE > rad.ORDER_PLACED_DATETIME
JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat ON cast(rad.PAT_ID as varchar) = pat.NATIVE_PATIENT_ID
JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ORDER_STATUS')}} ost ON rad.ORDER_STATUS_ID = ost.ORDER_STATUS_ID
JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PROCEDURE')}} prc ON cast(rad.PROCEDURE_ID as varchar) = cast(prc.PROCEDURE_ID_SK as varchar)
JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} fdte ON TO_DATE(rad.finalizing_datetime) = fdte.actual_date
JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} ordte ON TO_DATE(rad.ORDER_PLACED_DATETIME) = ordte.actual_date
JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT_BASE_CLASS')}} pbc ON rad.PATIENT_BASE_CLASS_KEY = pbc.NATIVE_PATIENT_BASE_CLASS_ID
JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT_ACCOUNT_CLASS')}} pac ON rad.PATIENT_ACCOUNT_CLASS_KEY = pac.ACCOUNT_CLASS_ID
JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT')}} ordep ON cast(rad.ORDERING_DEPARTMENT_ID as varchar) = ordep.NATIVE_DEPARTMENT_ID
JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT')}} perfdep ON cast(rad.PERFORMING_DEPARTMENT_ID as varchar) = perfdep.NATIVE_DEPARTMENT_ID
WHERE
REPLACE(REPLACE(prc.procedure_category_id,'IMG'),'ORDERABLES')   IN  ( ' CT ',' NM ',' MRI ',' MAMMOGRAPHY '  )
AND fdte.ACTUAL_DATE  >=  TO_DATE('{{ var('fact_cancer_timeline_event')['img_stdy_dt'] }}','mm/dd/yyyy') and
rad.PROCEDURE_ID  NOT IN {{ var('fact_cancer_timeline_event')['img_stdy_prc_key'] }} 
),

CTE6 AS (select PAT_CANCER_COHORT_ID_SK, MRN, DAY_ZERO_DATE,  PAT_KEY ,
         CASE_TYPE,TREATMENT_TYPE,  TAKEN_TIME,
         TRIAGED, ADMITTED, DISCHARGED,ERVISITID,
         EVENT_CATEGORY, EVENT_DESC,EVENT_END_DTTM, EVENT_DURATION,SECOND_EVENT_DURATION,
         KEY_START, KEY_TABLE_START, KEY_END, KEY_TABLE_END,
         EVENT_IDENTIFIER, EVENT_IDENTIFIER_DESC, SECOND_EVENT_IDENTIFIER, SECOND_EVENT_IDENTIFIER_DESC,
         CANCER_INTRDSCPLNRY_TEAM_DESC,
         ORDERING_DEPT, PERFORMING_LAB, SOURCE_TEST_REQUEST, PATH_ORDER_AUTH_PROV_KEY, PATH_ORDER_PAYOR_KEY, CANCER_OCCRRNC_TYPE_DESC,
         ACTIVE_CANCER_FLAG, OVRLPPNG_CANCER_FLAG, SECOND_EVENT_START_DATE_TIME, SECOND_EVENT_END_DATE_TIME,
         THIRD_EVENT_START_DATE_TIME , THIRD_EVENT_END_DATE_TIME, THIRD_EVENT_DURATION, THIRD_EVENT_IDENTIFIER, THIRD_EVENT_IDENTIFIER_DESC, LAST_MODIFIED_DATE
    from (select cc.pat_cancer_cohort_id_sk, pat.mrn, cc.day_zero_date, cc.patient_id as pat_key,
                    cc.case_type, d.treatment_type,d.taken_time,
                    gg.triaged, f.admitted, f.discharged,gg.NATIVE_ER_VISIT_ID as ervisitid,
                    'MEDICAL ONCOLOGY' AS event_category,
                    'MED ONC TREATMENT DATE TO ADMISSION AND LOS' AS event_desc,
                    case when gg.triaged is not null then gg.triaged
                        else f.admitted
                        end   event_end_dttm,
                    case when gg.triaged is not null then ROUND((CAST(gg.triaged AS DATE) - CAST(d.taken_time AS DATE)) * 1440, 0)
                        else ROUND((CAST(f.admitted AS DATE) - CAST(d.taken_time AS DATE)) * 1440, 0)
                        end   event_duration, 
                    case when gg.triaged is not null then ROUND((CAST(gg.discharged AS DATE) - CAST(gg.triaged AS DATE)) * 1440, 0) 
                     else null  end   second_event_duration, 
                    d.CANCER_MED_ONC_TREATMENT_ID as key_start, 'CDW_CLINICAL.FACT_CANCER_MED_ONC_TREATMENT' AS key_table_start,
                    d.CANCER_MED_ONC_TREATMENT_ID as key_end, 'CDW_CLINICAL.FACT_CANCER_MED_ONC_TREATMENT' AS key_table_end, 
                    d.patient_encounter_csn_id event_identifier,  'CSN' AS event_identifier_desc,                   
                    case when gg.triaged is not null then gg.NATIVE_ER_VISIT_ID else null end second_event_identifier,
                    case when gg.triaged is not null then  'ERVISITID' else null end second_event_identifier_desc,
                    g.CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION AS cancer_intrdscplnry_team_desc,
                    d.location_name AS ordering_dept, d.department_name as performing_lab,
                    case when d.INPATIENT_DEPARTMENT_YN = 'Y' then 'Inpatient' else 'Outpatient' end source_test_request,
                    cc.PATH_ORDER_AUTH_PROVIDER_ID AS path_order_auth_prov_key, cc.PATH_ORDER_PAYOR_ID AS path_order_payor_key, h.CANCER_OCCURRENCE_TYPE_DESCRIPTION AS cancer_occrrnc_type_desc,
                    cc.active_cancer_flag, cc.OVERLAPPING_CANCER_FLAG AS ovrlppng_cancer_flag,   
                    case when gg.triaged is not null then triaged
                        else null  end second_event_start_date_time, 
                    case when gg.triaged is not null then gg.discharged
                        else null  end second_event_end_date_time,
                    case when gg.triaged is not null then triaged
                        else f.admitted end third_event_start_date_time,
                    f.discharged as third_event_end_date_time,
                    case when triaged is not null then ROUND((CAST(f.discharged AS DATE) - CAST(gg.triaged AS DATE)) * 1440, 0) 
                        else ROUND((CAST(f.discharged AS DATE) - CAST(f.admitted AS DATE)) * 1440, 0)   end third_event_duration,
                    f.native_account_number_id AS third_event_identifier, 'INPATIENT HAR' as third_event_identifier_desc,
                   row_number() OVER (partition by pat.mrn order by  d.taken_time desc) as seq1, pat.LAST_MODIFIED_DATE
                from {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
                join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}}  pat
                    on cast(cc.patient_id as varchar) = pat.native_patient_id
                join {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_MED_ONC_TREATMENT')}}  d
                    on pat.mrn = d.patient_mrn_id
                join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}}  e
                    on DATE_TRUNC('DAY', d.treatment_signed_datetime) = e.ACTUAL_DATE
                left join  {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_INTERDISCIPLINARY_TEAM')}}  g
                    on cast(cc.CANCER_INTERDISCIPLINARY_TEAM_ID as varchar) = cast(g.CANCER_INTERDISCIPLINARY_TEAM_ID_SK as varchar)
                left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_OCCURRENCE_TYPE')}}  h
                    on cast(cc.CANCER_OCCURRENCE_TYPE_ID as varchar) = cast(h.CANCER_OCCURRENCE_TYPE_ID_SK as varchar)
                join {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER')}} f
                    on pat.native_patient_id = f.patient_id
                    and f.admitted >= d.taken_time
                    and f.admitted <= d.taken_time+30 
                left join {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER')}} gg
                    on f.native_inpatient_id = gg.NATIVE_ER_VISIT_ID
                where d.treatment_signed_datetime >= cc.day_zero_date
                and d.treatment_signed_datetime >= to_date('{{ var('fact_cancer_timeline_event')['cllctn_date'] }}','dd-mon-yy')
                and cc.CANCER_INTERDISCIPLINARY_TEAM_ID not in {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}              
    ) where seq1 = 1
 UNION
select PAT_CANCER_COHORT_ID_SK, mrn, day_zero_date,  pat_key ,
         case_type,treatment_type,  order_datetime, 
         triaged, admitted, discharged,ervisitid,
         event_category, event_desc,event_end_dttm, event_duration,second_event_duration,
          key_start, key_table_start, key_end, key_table_end,
          event_identifier, event_identifier_desc, second_event_identifier, second_event_identifier_desc,
          cancer_intrdscplnry_team_desc,
          ordering_dept, performing_lab, source_test_request, path_order_auth_prov_key, path_order_payor_key, cancer_occrrnc_type_desc,
          active_cancer_flag, ovrlppng_cancer_flag, second_event_start_date_time, second_event_end_date_time,
         third_event_start_date_time , third_event_end_date_time, third_event_duration, third_event_identifier, third_event_identifier_desc, LAST_MODIFIED_DATE
    from (select cc.pat_cancer_cohort_id_sk, pat.mrn, cc.day_zero_date, cc.patient_id as pat_key,
                    cc.case_type, d.treatment_type,d.order_datetime,
                    gg.triaged, f.admitted, f.discharged,gg.native_er_visit_id as ervisitid,
                    'MEDICAL ONCOLOGY' AS event_category,
                    'MED ONC TREATMENT DATE TO ADMISSION AND LOS' AS event_desc,
                    case when gg.triaged is not null then gg.triaged
                        else f.admitted
                        end   event_end_dttm,
                    case when gg.triaged is not null then ROUND((CAST(gg.triaged AS DATE) - CAST(d.order_datetime AS DATE)) * 1440, 0) 
                        else ROUND((CAST(f.admitted AS DATE) - CAST(d.order_datetime AS DATE)) * 1440, 0) 
                        end   event_duration, 
                    case when gg.triaged is not null then ROUND((CAST(gg.discharged AS DATE) - CAST(gg.triaged AS DATE)) * 1440, 0)
                        else ROUND((CAST(f.discharged AS DATE) - CAST(f.admitted AS DATE)) * 1440, 0) 
                        end   second_event_duration,   
                    d.cancer_med_onc_treatment_id as key_start, 'CDW_CLINICAL.FACT_CANCER_MED_ONC_TREATMENT' AS key_table_start,
                    d.cancer_med_onc_treatment_id as key_end, 'CDW_CLINICAL.FACT_CANCER_MED_ONC_TREATMENT' AS key_table_end,     
                    d.patient_encounter_csn_id event_identifier,  'CSN' as event_identifier_desc,                   
                    case when gg.triaged is not null then gg.native_er_visit_id else null end second_event_identifier,
                    case when gg.triaged is not null then  'ERVISITID' else null end second_event_identifier_desc,
                   g.CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION AS cancer_intrdscplnry_team_desc,
                   d.location_name AS ordering_dept, d.department_name as performing_lab,
                   case when d.INPATIENT_DEPARTMENT_YN = 'Y' then 'Inpatient' else 'Outpatient' end source_test_request,
                   cc.PATH_ORDER_AUTH_PROVIDER_ID AS path_order_auth_prov_key, cc.PATH_ORDER_PAYOR_ID AS path_order_payor_key, h.CANCER_OCCURRENCE_TYPE_DESCRIPTION AS cancer_occrrnc_type_desc,
                   cc.active_cancer_flag, cc.OVERLAPPING_CANCER_FLAG AS ovrlppng_cancer_flag, 
                   case when gg.triaged is not null then gg.triaged
                        else null  end second_event_start_date_time, 
                   case when gg.triaged is not null then gg.discharged
                        else null  end second_event_end_date_time,                  
                   case when gg.triaged is not null then triaged
                        else f.admitted end third_event_start_date_time,
                   f.discharged as third_event_end_date_time,
                   case when gg.triaged is not null then ROUND((CAST(f.discharged AS DATE) - CAST(gg.triaged AS DATE)) * 1440, 0) 
                        else ROUND((CAST(f.discharged AS DATE) - CAST(f.admitted AS DATE)) * 1440, 0)    end third_event_duration,
                   f.native_account_number_id AS third_event_identifier, 'INPATIENT HAR' AS third_event_identifier_desc,                  
                   row_number() OVER (partition by pat.mrn order by  d.order_datetime desc) as seq1, pat.LAST_MODIFIED_DATE
                from
{{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
                join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}}  pat
                    on cast(cc.patient_id as varchar) = pat.native_patient_id
                join {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_MED_ONC_TREATMENT')}} d
                    on pat.mrn = d.patient_mrn_id
                join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} e
                    on DATE_TRUNC('DAY', d.treatment_signed_datetime) = e.ACTUAL_DATE
                left join  {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_INTERDISCIPLINARY_TEAM')}} g
                    on cast(cc.CANCER_INTERDISCIPLINARY_TEAM_ID as varchar) = cast(g.CANCER_INTERDISCIPLINARY_TEAM_ID_SK as varchar)
                left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_OCCURRENCE_TYPE')}} h
                    on cast(cc.CANCER_OCCURRENCE_TYPE_ID as varchar) = cast(h.CANCER_OCCURRENCE_TYPE_ID_SK as varchar)
                join {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER')}} f
                    on pat.native_patient_id = f.patient_id
                    and f.admitted >= d.order_datetime
                    and f.admitted <= d.order_datetime+30 
                left join {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER')}} gg
                    on f.native_inpatient_id = gg.native_er_visit_id
                where
d.treatment_signed_datetime >= cc.day_zero_date
                and d.treatment_signed_datetime >= to_date('{{ var('fact_cancer_timeline_event')['cllctn_date'] }}','dd-mon-yy')
                and cc.CANCER_INTERDISCIPLINARY_TEAM_ID not in {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}
                and upper(d.treatment_type) in ('ORALCHEMO')
    ) where seq1 = 1
 order by mrn),

CTE7 AS (select PAT_CANCER_COHORT_ID_SK, MRN, DAY_ZERO_DATE,  PAT_KEY ,
             CASE_TYPE, CONTACT_DATE, RAD_DATEKEY, VISIT_TYPE, EVENT_CATEGORY, EVENT_DESC, EVENT_END_DTTM,
             EVENT_DURATION, SECOND_EVENT_DURATION,
             INPATIENTID, ERVISITID, ADMITTED, DISCHARGED, TRIAGED,
             KEY_START, KEY_TABLE_START, KEY_END, KEY_TABLE_END,
             EVENT_IDENTIFIER, EVENT_IDENTIFIER_DESC, SECOND_EVENT_IDENTIFIER, SECOND_EVENT_IDENTIFIER_DESC,
             CANCER_INTRDSCPLNRY_TEAM_DESC,
             ORDERING_DEPT, PERFORMING_LAB, SOURCE_TEST_REQUEST, PROV_ID, PAYOR_ID,
             CANCER_OCCRRNC_TYPE_DESC, ACTIVE_CANCER_FLAG, OVRLPPNG_CANCER_FLAG,
             SECOND_EVENT_START_DATE_TIME, SECOND_EVENT_END_DATE_TIME,
             THIRD_EVENT_START_DATE_TIME,THIRD_EVENT_END_DATE_TIME,THIRD_EVENT_DURATION,
             THIRD_EVENT_IDENTIFIER, THIRD_EVENT_IDENTIFIER_DESC, LAST_MODIFIED_DATE
          from (select cc.pat_cancer_cohort_id_sk, pat.mrn, cc.day_zero_date, cc.patient_id as pat_key,
                         cc.case_type,
                         d.contact_date, g.date_key as rad_datekey, d.visit_type,
                         'RADIATION ONCOLOGY' AS event_category,
                         'RAD ONC TREATMENT DATE TO ADMISSION AND LOS' AS event_desc,
                         case when gg.triaged is not null then gg.triaged
                             else ff.admitted
                            end   event_end_dttm,
                        case when gg.triaged is not null then ROUND((CAST(gg.triaged AS DATE) - CAST(d.contact_date AS DATE)) * 1440, 0)
                            else ROUND((CAST(ff.admitted AS DATE) - CAST(d.contact_date AS DATE)) * 1440, 0)
                            end   event_duration, 
                        case when gg.triaged is not null then ROUND((CAST(gg.discharged AS DATE) - CAST(gg.triaged AS DATE)) * 1440, 0) 
                            else null   end   second_event_duration, 
                        ff.native_inpatient_id as inpatientid, gg.native_er_visit_id as ervisitid, ff.admitted, ff.discharged, gg.triaged,
                         d.CANCER_RADIATION_ONCOLOGY_TREATMENT_ID as key_start, 'CDW_CLINICAL.FACT_CANCER_MED_RAD_TREATMENT' AS key_table_start,
                         d.CANCER_RADIATION_ONCOLOGY_TREATMENT_ID as key_end, 'CDW_CLINICAL.FACT_CANCER_MED_RAD_TREATMENT' AS key_table_end,                        
                         d.patient_encounter_csn_id AS event_identifier, 'CSN' AS event_identifier_desc,                              
                         case when gg.triaged is not null then gg.native_er_visit_id else null end second_event_identifier,
                         case when gg.triaged is not null then  'ERVISITID' else null end second_event_identifier_desc,                      
                         h.CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION AS cancer_intrdscplnry_team_desc,
                         cc.ordering_department as ordering_dept, cc.performing_lab, cc.source_test_request, d.prov_id, d.payor_id,
                         i.CANCER_OCCURRENCE_TYPE_DESCRIPTION AS cancer_occrrnc_type_desc, cc.active_cancer_flag, cc.OVERLAPPING_CANCER_FLAG AS ovrlppng_cancer_flag,
                         case when gg.triaged is not null then gg.triaged
                        else null  end second_event_start_date_time,   
                         case when gg.triaged is not null then gg.discharged
                           else null  end second_event_end_date_time,
                         case when gg.triaged is not null then gg.triaged
                           else ff.admitted end third_event_start_date_time,
                         ff.discharged as third_event_end_date_time,
                         case when gg.triaged is not null then ROUND((CAST(ff.discharged AS DATE) - CAST(gg.triaged AS DATE)) * 1440, 0) 
                           else ROUND((CAST(ff.discharged AS DATE) - CAST(ff.admitted AS DATE)) * 1440, 0)   end third_event_duration,
                         ff.native_account_number_id as third_event_identifier, 'INPATIENT HAR' as third_event_identifier_desc,                           
                        row_number() OVER (partition by pat.mrn  order by d.contact_date desc) as seq, pat.LAST_MODIFIED_DATE
                    from
{{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
                    join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat
                        on cast(cc.patient_id as varchar) = pat.native_patient_id
                    join {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_MED_RAD_TREATMENT')}} d
                        on pat.mrn = d.patient_mrn_id
                    join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} g
                        on DATE_TRUNC('DAY', d.contact_date) = g.ACTUAL_DATE
                    left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_INTERDISCIPLINARY_TEAM')}} h
                        on cast(cc.CANCER_INTERDISCIPLINARY_TEAM_ID as varchar) = cast(h.CANCER_INTERDISCIPLINARY_TEAM_ID_SK as varchar)
                    left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_OCCURRENCE_TYPE')}} i
                        on cast(cc.CANCER_OCCURRENCE_TYPE_ID as varchar) = cast(i.CANCER_OCCURRENCE_TYPE_ID_SK as varchar)
                    join {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER')}} ff
                        on pat.native_patient_id = ff.patient_id
                        and ff.admitted >= d.contact_date
                        and ff.admitted <= d.contact_date+30 
                    left join {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER')}} gg
                            on ff.native_inpatient_id = gg.native_er_visit_id
                    where
d.contact_date >= cc.day_zero_date
                    and d.contact_date >= to_date('{{ var('fact_cancer_timeline_event')['cllctn_date'] }}','dd-mon-yy')
                    and upper(d.visit_type) in {{ var('fact_cancer_timeline_event')['visit_type'] }}
                    and cc.CANCER_INTERDISCIPLINARY_TEAM_ID not in {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}
       ) where seq = 1),

CTE8 AS( SELECT PAT_CANCER_COHORT_ID_SK, MRN, DAY_ZERO_DATE,  PAT_KEY ,
         CASE_TYPE,TREATMENT_TYPE,  TAKEN_TIME,
         TRIAGED, ERVISITID,
         EVENT_CATEGORY, EVENT_DESC,EVENT_END_DTTM, EVENT_DURATION,SECOND_EVENT_DURATION,
          KEY_START, KEY_TABLE_START, KEY_END, KEY_TABLE_END,
          EVENT_IDENTIFIER, EVENT_IDENTIFIER_DESC, SECOND_EVENT_IDENTIFIER, SECOND_EVENT_IDENTIFIER_DESC,
          CANCER_INTRDSCPLNRY_TEAM_DESC,
          ORDERING_DEPT, PERFORMING_LAB, SOURCE_TEST_REQUEST, PATH_ORDER_AUTH_PROV_KEY, PATH_ORDER_PAYOR_KEY, CANCER_OCCRRNC_TYPE_DESC,
          ACTIVE_CANCER_FLAG, OVRLPPNG_CANCER_FLAG, SECOND_EVENT_START_DATE_TIME, SECOND_EVENT_END_DATE_TIME, LAST_MODIFIED_DATE
    from (select cc.pat_cancer_cohort_id_sk, pat.mrn, cc.day_zero_date, cc.patient_id as pat_key,
                    cc.case_type, d.treatment_type,d.taken_time, 
                    gg.triaged, gg.native_er_visit_id as ervisitid,
                    'MEDICAL ONCOLOGY' AS event_category,
                   'MED ONC TREATMENT DATE TO ER ADMISSION AND LOS' AS event_desc,
                    gg.triaged as event_end_dttm,
                    ROUND((CAST(gg.triaged AS DATE) - CAST(d.taken_time AS DATE)) * 1440, 0)  AS event_duration, 
                    ROUND((CAST(gg.discharged AS DATE) - CAST(gg.triaged AS DATE)) * 1440, 0)   AS second_event_duration,   
                    d.CANCER_MED_ONC_TREATMENT_ID AS key_start, 'CDW_CLINICAL.FACT_CANCER_MED_ONC_TREATMENT' AS key_table_start,
                    d.CANCER_MED_ONC_TREATMENT_ID AS key_end, 'CDW_CLINICAL.FACT_CANCER_MED_ONC_TREATMENT' AS key_table_end,      
                    d.patient_encounter_csn_id AS event_identifier,  'CSN' AS event_identifier_desc,
                    gg.native_er_visit_id AS second_event_identifier, 'ERVISITID' AS second_event_identifier_desc,
                    g.CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION AS cancer_intrdscplnry_team_desc,
                    d.location_name as ordering_dept, d.department_name AS performing_lab,
                    case when d.INPATIENT_DEPARTMENT_YN = 'Y' then 'Inpatient' else 'Outpatient' end source_test_request,
                    cc.PATH_ORDER_AUTH_PROVIDER_ID AS path_order_auth_prov_key, cc.PATH_ORDER_PAYOR_ID AS path_order_payor_key, h.CANCER_OCCURRENCE_TYPE_DESCRIPTION AS cancer_occrrnc_type_desc,
                    cc.active_cancer_flag, cc.OVERLAPPING_CANCER_FLAG AS ovrlppng_cancer_flag,    
                    gg.triaged AS second_event_start_date_time, 
                    gg.discharged AS second_event_end_date_time,                 
                   row_number() OVER (partition by pat.mrn order by  d.taken_time desc) as seq1, pat.LAST_MODIFIED_DATE
                from {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
                join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}}  pat on CAST(cc.patient_id AS VARCHAR) = pat.NATIVE_PATIENT_ID
                join {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_MED_ONC_TREATMENT')}} d on pat.mrn = d.patient_mrn_id
                join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} e on DATE_TRUNC('DAY', d.treatment_signed_datetime) = e.ACTUAL_DATE
                left join  {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_INTERDISCIPLINARY_TEAM')}} g on CAST(cc.CANCER_INTERDISCIPLINARY_TEAM_ID AS VARCHAR) = CAST(g.CANCER_INTERDISCIPLINARY_TEAM_ID_SK AS VARCHAR)
                left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_OCCURRENCE_TYPE')}} h on CAST(cc.CANCER_OCCURRENCE_TYPE_ID AS VARCHAR) = CAST(h.CANCER_OCCURRENCE_TYPE_ID_SK AS VARCHAR)
                join {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER')}} gg on pat.native_patient_id = gg.native_patient_id
                    and gg.triaged >= d.taken_time
                    and gg.triaged <= d.taken_time+30 
                where d.treatment_signed_datetime >= cc.day_zero_date
                and d.treatment_signed_datetime >= to_date('{{ var('fact_cancer_timeline_event')['cllctn_date'] }}','dd-mon-yy')
                and cc.CANCER_INTERDISCIPLINARY_TEAM_ID not in {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}
                and gg.er_disposition_description not in ('Inpatient Admission')
    ) where seq1 = 1
UNION

select PAT_CANCER_COHORT_ID_SK, mrn, day_zero_date,  pat_key ,
         case_type,treatment_type,  order_datetime,
         triaged, ervisitid,
         event_category, event_desc,event_end_dttm, event_duration,second_event_duration,
          key_start, key_table_start, key_end, key_table_end,
          event_identifier, event_identifier_desc, second_event_identifier, second_event_identifier_desc, cancer_intrdscplnry_team_desc,
          ordering_dept, performing_lab, source_test_request, path_order_auth_prov_key, path_order_payor_key, cancer_occrrnc_type_desc,
          active_cancer_flag, ovrlppng_cancer_flag, second_event_start_date_time, second_event_end_date_time, LAST_MODIFIED_DATE
    from (select cc.pat_cancer_cohort_id_sk, pat.mrn, cc.day_zero_date, cc.patient_id as pat_key,
                    cc.case_type, d.treatment_type,d.order_datetime, 
                    gg.triaged, gg.native_er_visit_id as ervisitid,
                    'MEDICAL ONCOLOGY' AS event_category,
                     'MED ONC TREATMENT DATE TO ER ADMISSION AND LOS' AS event_desc,
                    gg.triaged AS event_end_dttm,
                    ROUND((CAST(gg.triaged AS DATE) - CAST(d.taken_time AS DATE)) * 1440, 0) AS event_duration, 
                    ROUND((CAST(gg.discharged AS DATE) - CAST(gg.triaged AS DATE)) * 1440, 0)  AS second_event_duration,   
                    d.CANCER_MED_ONC_TREATMENT_ID AS key_start, 'CDW_CLINICAL.FACT_CANCER_MED_ONC_TREATMENT' AS  key_table_start,
                    d.CANCER_MED_ONC_TREATMENT_ID AS key_end, 'CDW_CLINICAL.FACT_CANCER_MED_ONC_TREATMENT' key_table_end,  
                    d.patient_encounter_csn_id AS event_identifier, 'CSN' AS event_identifier_desc,
                    gg.native_er_visit_id AS second_event_identifier, 'ERVISITID' AS second_event_identifier_desc,
                    g.CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION AS cancer_intrdscplnry_team_desc,
                    d.location_name AS ordering_dept, d.department_name AS performing_lab,
                    case when d.INPATIENT_DEPARTMENT_YN = 'Y' then 'Inpatient' else 'Outpatient' end source_test_request,
                    cc.PATH_ORDER_AUTH_PROVIDER_ID AS path_order_auth_prov_key, cc.PATH_ORDER_PAYOR_ID AS path_order_payor_key, h.CANCER_OCCURRENCE_TYPE_DESCRIPTION AS cancer_occrrnc_type_desc,
                    cc.active_cancer_flag, cc.OVERLAPPING_CANCER_FLAG AS ovrlppng_cancer_flag,    
                    gg.triaged AS second_event_start_date_time, 
                    gg.discharged AS second_event_end_date_time,                 
                   row_number() OVER (partition by pat.mrn order by  d.taken_time DESC) as seq1, pat.LAST_MODIFIED_DATE
                from {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
                join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat on CAST(cc.patient_id AS VARCHAR)= pat.native_patient_id
                join {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_MED_ONC_TREATMENT')}} d on pat.mrn = d.patient_mrn_id
                join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} e on DATE_TRUNC('DAY', d.treatment_signed_datetime) = e.ACTUAL_DATE
                left join  {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_INTERDISCIPLINARY_TEAM')}} g on CAST(cc.CANCER_INTERDISCIPLINARY_TEAM_ID AS VARCHAR) = CAST(g.CANCER_INTERDISCIPLINARY_TEAM_ID_SK AS VARCHAR)
                left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_OCCURRENCE_TYPE')}} h on CAST(cc.CANCER_OCCURRENCE_TYPE_ID AS VARCHAR) = CAST(h.CANCER_OCCURRENCE_TYPE_ID_SK AS VARCHAR) 
                join {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER')}} gg
                    on pat.native_patient_id = gg.native_patient_id
                    and gg.triaged >= d.order_datetime
                    and gg.triaged <= d.order_datetime+30 
                where d.treatment_signed_datetime >= cc.day_zero_date
                and d.treatment_signed_datetime >= to_date('{{ var('fact_cancer_timeline_event')['cllctn_date'] }}','dd-mon-yy')
                and cc.CANCER_INTERDISCIPLINARY_TEAM_ID not in {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}
                and gg.er_disposition_description not in ('Inpatient Admission')
                and upper(d.treatment_type) in ('ORALCHEMO')
    ) where seq1 = 1
 order by mrn),

CTE9 AS (select PAT_CANCER_COHORT_ID_SK,
 MRN,
 DAY_ZERO_DATE,
 
PAT_KEY,
 CASE_REQUEST_ORDER_DATETIME,
 ORDER_DATEKEY,
 PROCEDURE_FINISHED_DTTM,
 FINISH_DATEKEY,
 EVENT_DURATION,
 EVENT_CATEGORY,
  EVENT_DESC,
  KEY_START,
 KEY_TABLE_START,
 KEY_END,
KEY_TABLE_END,
 TREATMENT_TYPE,
 EVENT_IDENTIFIER,
 EVENT_IDENTIFIER_DESC,
 CANCER_INTRDSCPLNRY_TEAM_DESC,
 ORDERING_DEPT,
 PERFORMING_LAB,
 SOURCE_TEST_REQUEST,
 PATH_ORDER_AUTH_PROV_KEY,
 PATH_ORDER_PAYOR_KEY,
 CANCER_OCCRRNC_TYPE_DESC,
 ACTIVE_CANCER_FLAG,
 OVRLPPNG_CANCER_FLAG,
 LAST_MODIFIED_DATE
from (select cc.pat_cancer_cohort_id_sk,
 pat.mrn,
 cc.day_zero_date,
cc.patient_id as pat_key,
 d.case_request_order_datetime,
 e.date_key as order_datekey,
 d.procedure_finished_datetime as PROCEDURE_FINISHED_DTTM,
 f.date_key as finish_datekey,
round((CAST(d.procedure_finished_datetime AS DATE) - CAST(d.case_request_order_datetime AS DATE)) * 1440,0) as event_duration,
'SURGICAL ONCOLOGY' AS event_category,
'SURG ONC CASE REQUEST/ORDER AND PROCEDURE FINISH' AS event_desc,
d.CANCER_PROCEDURE_SURGERY_ID AS key_start,
 'CDW_CLINICAL.FACT_CANCER_CENTER_PROCEDURE' AS key_table_start,
d.CANCER_PROCEDURE_SURGERY_ID as key_end,
 'CDW_CLINICAL.FACT_CANCER_CENTER_PROCEDURE' AS key_table_end,
d.OR_PROCEDURE_BUCKET AS treatment_type,
d.patient_encounter_csn_id AS event_identifier,
 'CSN' AS event_identifier_desc,
g.CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION AS cancer_intrdscplnry_team_desc,
cc.ORDERING_DEPARTMENT AS ordering_dept,
 cc.performing_lab,
 cc.source_test_request,
 cc.PATH_ORDER_AUTH_PROVIDER_ID AS path_order_auth_prov_key,
 cc.PATH_ORDER_PAYOR_ID AS path_order_payor_key,
 h.CANCER_OCCURRENCE_TYPE_DESCRIPTION AS cancer_occrrnc_type_desc,
cc.active_cancer_flag,
 cc.OVERLAPPING_CANCER_FLAG AS ovrlppng_cancer_flag ,
   row_number() OVER (partition by cc.pat_cancer_cohort_id_sk order by d.procedure_finished_datetime desc) as seq, pat.LAST_MODIFIED_DATE
from {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}}  pat
on CAST(cc.patient_id AS VARCHAR) = pat.native_patient_id
join {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_CENTER_PROCEDURE')}}  d
on pat.mrn = d.patient_mrn_id
join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}}  e
on DATE_TRUNC('DAY', d.case_request_order_datetime) = e.ACTUAL_DATE
join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}}  f
on DATE_TRUNC('DAY', d.procedure_finished_datetime) = f.ACTUAL_DATE
left join  {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_INTERDISCIPLINARY_TEAM')}}  g
on CAST(cc.CANCER_INTERDISCIPLINARY_TEAM_ID AS VARCHAR) = CAST(g.CANCER_INTERDISCIPLINARY_TEAM_ID_SK AS VARCHAR)
left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_OCCURRENCE_TYPE')}}  h
on CAST(cc.CANCER_OCCURRENCE_TYPE_ID AS VARCHAR) = CAST(h.CANCER_OCCURRENCE_TYPE_ID_SK AS VARCHAR)
where d.procedure_finished_datetime >= to_date('{{ var('fact_cancer_timeline_event')['cllctn_date'] }}','dd-mon-yy')
and upper(cancer_type) = 'MALIGNANT'
and cc.CANCER_INTERDISCIPLINARY_TEAM_ID not in {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}
and d.case_name is not null
order by pat.mrn ---cc.patient_id
  ) where seq = 1
UNION
select PAT_CANCER_COHORT_ID_SK,
 mrn,
 day_zero_date,
 
pat_key,
 case_request_order_datetime,
 order_datekey,
 procedure_finished_dttm,
 finish_datekey,
 event_duration,
 event_category,
  event_desc,
  key_start,
 key_table_start,
 key_end,
key_table_end,
 treatment_type,
 event_identifier,
 event_identifier_desc,
 cancer_intrdscplnry_team_desc,
 ordering_dept,
 performing_lab,
 source_test_request,
 path_order_auth_prov_key,
 path_order_payor_key,
 cancer_occrrnc_type_desc,
 active_cancer_flag,
 ovrlppng_cancer_flag, LAST_MODIFIED_DATE
from (select cc.pat_cancer_cohort_id_sk,
 pat.mrn,
 cc.day_zero_date,
cc.patient_id as pat_key,
 d.case_request_order_datetime,
 e.date_key as order_datekey,
 d.procedure_finished_datetime as procedure_finished_dttm,
 f.date_key as finish_datekey,
round((CAST(d.procedure_finished_datetime AS DATE) - CAST(d.case_request_order_datetime AS DATE)) * 1440,0) as event_duration,
'SURGICAL ONCOLOGY' AS event_category,
'SURG ONC CASE REQUEST/ORDER AND PROCEDURE FINISH' AS event_desc,
d.CANCER_PROCEDURE_SURGERY_ID AS key_start,
 'CDW_CLINICAL.FACT_CANCER_CENTER_PROCEDURE' AS key_table_start,
d.CANCER_PROCEDURE_SURGERY_ID AS key_end,
 'CDW_CLINICAL.FACT_CANCER_CENTER_PROCEDURE' AS key_table_end,
D.OR_PROCEDURE_BUCKET AS treatment_type,
d.patient_encounter_csn_id  AS event_identifier,
 'CSN' AS event_identifier_desc,
g.CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION AS cancer_intrdscplnry_team_desc,
cc.ORDERING_DEPARTMENT AS ordering_dept,
 cc.performing_lab,
 cc.source_test_request,
 cc.PATH_ORDER_AUTH_PROVIDER_ID AS path_order_auth_prov_key,
 cc.PATH_ORDER_PAYOR_ID AS path_order_payor_key,
 h.CANCER_OCCURRENCE_TYPE_DESCRIPTION AS cancer_occrrnc_type_desc,
cc.active_cancer_flag,
 cc.OVERLAPPING_CANCER_FLAG AS ovrlppng_cancer_flag ,
row_number() OVER (partition by cc.pat_cancer_cohort_id_sk order by d.procedure_finished_datetime desc) as seq, pat.LAST_MODIFIED_DATE
from {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}}  pat
on CAST(cc.patient_id AS VARCHAR) = pat.native_patient_id
join {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_CENTER_PROCEDURE')}}  d
on pat.mrn = d.patient_mrn_id
join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}}  e
on DATE_TRUNC('DAY', d.case_request_order_datetime) = e.ACTUAL_DATE
join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}}  f
on DATE_TRUNC('DAY', d.procedure_finished_datetime) = f.ACTUAL_DATE
left join  {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_INTERDISCIPLINARY_TEAM')}}  g
on CAST(cc.CANCER_INTERDISCIPLINARY_TEAM_ID AS VARCHAR) = CAST(g.CANCER_INTERDISCIPLINARY_TEAM_ID_SK AS VARCHAR)
left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_OCCURRENCE_TYPE')}}  h
on CAST(cc.CANCER_OCCURRENCE_TYPE_ID AS VARCHAR) = CAST(h.CANCER_OCCURRENCE_TYPE_ID_SK AS VARCHAR)
where d.procedure_finished_datetime >= to_date('{{ var('fact_cancer_timeline_event')['cllctn_date'] }}','dd-mon-yy')
and upper(d.cancer_type) = 'MALIGNANT'
and cc.CANCER_INTERDISCIPLINARY_TEAM_ID not in {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}
--and d.edw_delete_flg = 'N' -- doubt
and d.case_name is null
order by pat.mrn
  ) where seq = 1),
  
union_filter as(
select *, row_number() OVER (partition by pat_cancer_cohort_id_sk order by procedure_finished_dttm desc) as seq from cte9
),

CTE10 AS (select
PAT_CANCER_COHORT_ID_SK,
 MRN,
 DAY_ZERO_DATE,
 
 PAT_KEY ,
         CASE_TYPE,
TREATMENT_TYPE,
  TREATMENT_SIGNED_DATETIME,
 TREAT_DATEKEY,
          TAKEN_TIME,
 EVENT_CATEGORY,
 EVENT_DESC,
EVENT_DURATION,
          KEY_START,
 KEY_TABLE_START,
 KEY_END,
 KEY_TABLE_END,
          EVENT_IDENTIFIER,
 EVENT_IDENTIFIER_DESC,
 CANCER_INTRDSCPLNRY_TEAM_DESC,
          ORDERING_DEPT,
 PERFORMING_LAB,
 SOURCE_TEST_REQUEST,
 PATH_ORDER_AUTH_PROV_KEY,
 PATH_ORDER_PAYOR_KEY,
 CANCER_OCCRRNC_TYPE_DESC,
          ACTIVE_CANCER_FLAG,
 OVRLPPNG_CANCER_FLAG, LAST_MODIFIED_DATE
from
(select cc.pat_cancer_cohort_id_sk,
 pat.mrn,
 cc.day_zero_date,
cc.patient_id as pat_key,
cc.case_type,
 d.treatment_type,
d.treatment_signed_datetime,
 e.date_key treat_datekey,
 d.taken_time,
                    'MEDICAL ONCOLOGY' AS event_category,
                    'MED ONC TREATMENT PLAN SIGNED AND FIRST TAKEN TIME INF/INJ' AS event_desc,
                    ROUND(DATEDIFF('minute',d.taken_time ,d.treatment_signed_datetime), 0) as event_duration,
                    d.CANCER_MED_ONC_TREATMENT_ID AS key_start,
 'CDW_CLINICAL.FACT_CANCER_MED_ONC_TREATMENT' AS key_table_start,
                    d.CANCER_MED_ONC_TREATMENT_ID AS key_end,
 'CDW_CLINICAL.FACT_CANCER_MED_ONC_TREATMENT' AS key_table_end,
                   d.patient_encounter_csn_id AS event_identifier,
 'CSN' AS event_identifier_desc,
 g.CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION AS cancer_intrdscplnry_team_desc,
cc.ORDERING_DEPARTMENT AS ordering_dept,
 cc.performing_lab,
 cc.source_test_request,
 cc.PATH_ORDER_AUTH_PROVIDER_ID AS path_order_auth_prov_key,
 cc.PATH_ORDER_PAYOR_ID AS path_order_payor_key,
 h.CANCER_OCCURRENCE_TYPE_DESCRIPTION AS cancer_occrrnc_type_desc,
cc.active_cancer_flag,
 cc.OVERLAPPING_CANCER_FLAG AS ovrlppng_cancer_flag ,
                  row_number() OVER (partition by pat.mrn order by  d.treatment_signed_datetime asc) as seq ,
                    row_number() OVER (partition by pat.mrn order by  d.taken_time asc) as seq1, pat.LAST_MODIFIED_DATE
                from {{ source('helix_analytics_de_proj_cdw','FACT_PATIENT_CANCER_COHORT')}} cc
                join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT')}} pat
                    on CAST(cc.patient_id AS VARCHAR) = pat.native_patient_id
                join {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_MED_ONC_TREATMENT')}} d
                    on pat.mrn = d.patient_mrn_id
                join {{ source('helix_analytics_de_proj_cdw','DIM_DATE')}} e
                    on DATE_TRUNC('DAY', d.treatment_signed_datetime) = e.ACTUAL_DATE
                left join  {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_INTERDISCIPLINARY_TEAM')}} g
                    on CAST(cc.CANCER_INTERDISCIPLINARY_TEAM_ID AS VARCHAR) = CAST(g.CANCER_INTERDISCIPLINARY_TEAM_ID_SK AS VARCHAR)
                left join {{ source('helix_analytics_de_proj_cdw','DIM_CANCER_OCCURRENCE_TYPE')}} h
                    on CAST(cc.CANCER_OCCURRENCE_TYPE_ID AS VARCHAR) = CAST(h.CANCER_OCCURRENCE_TYPE_ID_SK AS VARCHAR) 
                where d.treatment_signed_datetime >= cc.day_zero_date
                and d.treatment_signed_datetime >= to_date('{{ var('fact_cancer_timeline_event')['cllctn_date'] }}','dd-mon-yy')
                and upper(d.treatment_type) not in ('ORALCHEMO')
                and cc.CANCER_INTERDISCIPLINARY_TEAM_ID not in  {{ var('fact_cancer_timeline_event')['cancer_intrdscplnry_team'] }}
    ) where seq = 1
    and seq1 = 1),

union_final as (

select
CTE1.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID,

CAST(CTE1.EVENT_CATEGORY AS VARCHAR) as EVENT_CATEGORY,

CAST(CTE1.EVENT_DESCRIPTION AS VARCHAR) as EVENT_DESCRIPTION,

CTE1.CONTACT_DATE as EVENT_START_DATE_TIME,

CTE1.TRIAGED as EVENT_END_DATETIME,

CTE1.EVENT_DURATION as EVENT_DURATION_MINUTES,

CAST(CTE1.MRN AS VARCHAR) as MRN,

CTE1.PAT_KEY as PATIENT_ID,

CAST(CTE1.EVENT_IDENTIFIER AS VARCHAR) as EVENT_IDENTIFIER,

CAST(CTE1.EVENT_IDENTIFIER_DESC AS VARCHAR) as EVENT_IDENTIFIER_DESCRIPTION,

CAST(CTE1.CANCER_INTRDSCPLNRY_TEAM_DESC AS VARCHAR) as CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION,

CAST(CTE1.VISIT_TYPE AS VARCHAR) as EVENT_SUB_CATEGORY,

CAST(CTE1.ORDERING_DEPT AS VARCHAR) as EVENT_START_LOCATION,

CAST(CTE1.PERFORMING_LAB AS VARCHAR) as EVENT_END_LOCATION,

CAST(CTE1.SOURCE_TEST_REQUEST AS VARCHAR) as EVENT_PATIENT_CLASS,

CAST(CTE1.PROV_ID AS VARCHAR) as EVENT_PROVIDER_ID,

CAST(CTE1.PAYOR_ID AS VARCHAR) as EVENT_PAYOR_ID,

CTE1.DAY_ZERO_DATE as FIRST_FINAL_VERIFIED_DATE,

CAST(CTE1.CANCER_OCCRRNC_TYPE_DESC AS VARCHAR) as CANCER_OCCURRENCE_TYPE_DESCRIPTION,

CAST(CTE1.ACTIVE_CANCER_FLAG AS VARCHAR) as ACTIVE_CANCER_FLAG,

CAST(CTE1.OVRLPPNG_CANCER_FLAG AS VARCHAR) as OVERLAPPING_CANCER_FLAG,
    CTE1.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
from CTE1

union all

select
CTE2.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID,

CAST(CTE2.EVENT_CATEGORY AS VARCHAR) as EVENT_CATEGORY,

CAST(CTE2.EVENT_DESC_COLL_ORD AS VARCHAR) as EVENT_DESCRIPTION,

CTE2.CC_COLLECTION_DATE as EVENT_START_DATE_TIME,

CTE2.ORDER_PLACED_DTTM as EVENT_END_DATETIME,

CTE2.EVENT_DURATION_COLL_ORDER as EVENT_DURATION_MINUTES,

CAST(CTE2.MRN AS VARCHAR) as MRN,

CTE2.PAT_KEY as PATIENT_ID,

CAST(CTE2.EVENT_IDENTIFIER AS VARCHAR) as EVENT_IDENTIFIER,

CAST(CTE2.EVENT_IDENTIFIER_DESC AS VARCHAR) as EVENT_IDENTIFIER_DESCRIPTION,

CAST(CTE2.CANCER_INTRDSCPLNRY_TEAM_DESC AS VARCHAR) as CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION,

CAST(CTE2.CATEGORY AS VARCHAR) as EVENT_SUB_CATEGORY,

CAST(CTE2.ORDERING_DEPT AS VARCHAR) as EVENT_START_LOCATION,

CAST(CTE2.PERFORMING_LAB AS VARCHAR) as EVENT_END_LOCATION,

CAST(CTE2.SOURCE_TEST_REQUEST AS VARCHAR) as EVENT_PATIENT_CLASS,

CAST(CTE2.PATH_ORDER_AUTH_PROV_KEY AS VARCHAR) as EVENT_PROVIDER_ID,

CAST(CTE2.PATH_ORDER_PAYOR_KEY AS VARCHAR) as EVENT_PAYOR_ID,

CTE2.DAY_ZERO_DATE as FIRST_FINAL_VERIFIED_DATE,

CAST(CTE2.CANCER_OCCRRNC_TYPE_DESC AS VARCHAR) as CANCER_OCCURRENCE_TYPE_DESCRIPTION,

CAST(CTE2.ACTIVE_CANCER_FLAG AS VARCHAR) as ACTIVE_CANCER_FLAG,

CAST(CTE2.OVRLPPNG_CANCER_FLAG AS VARCHAR) as OVERLAPPING_CANCER_FLAG,
    CTE2.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
from CTE2

union all

select
CTE2.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID,
CAST(CTE2.EVENT_CATEGORY AS VARCHAR) as EVENT_CATEGORY,
CAST(CTE2.event_desc_ord_final AS VARCHAR) as EVENT_DESCRIPTION,
CTE2.ORDER_PLACED_DTTM as EVENT_START_DATE_TIME,
CTE2.FINALIZING_DTTM as EVENT_END_DATETIME,
CTE2.EVENT_DURATION_ORDER_FINAL as EVENT_DURATION_MINUTES,
CAST(CTE2.MRN AS VARCHAR) as MRN,
CTE2.PAT_KEY as PATIENT_ID,
CAST(CTE2.EVENT_IDENTIFIER AS VARCHAR) as EVENT_IDENTIFIER,
CAST(CTE2.EVENT_IDENTIFIER_DESC AS VARCHAR) as EVENT_IDENTIFIER_DESCRIPTION,
CAST(CTE2.CANCER_INTRDSCPLNRY_TEAM_DESC AS VARCHAR) as CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION,
CAST(CTE2.CATEGORY AS VARCHAR) as EVENT_SUB_CATEGORY,
CAST(CTE2.ORDERING_DEPT AS VARCHAR) as EVENT_START_LOCATION,
CAST(CTE2.PERFORMING_LAB AS VARCHAR) as EVENT_END_LOCATION,
CAST(CTE2.SOURCE_TEST_REQUEST AS VARCHAR) as EVENT_PATIENT_CLASS,
CAST(CTE2.PATH_ORDER_AUTH_PROV_KEY AS VARCHAR) as EVENT_PROVIDER_ID,
CAST(CTE2.PATH_ORDER_PAYOR_KEY AS VARCHAR) as EVENT_PAYOR_ID,
CTE2.DAY_ZERO_DATE as FIRST_FINAL_VERIFIED_DATE,
CAST(CTE2.CANCER_OCCRRNC_TYPE_DESC AS VARCHAR) as CANCER_OCCURRENCE_TYPE_DESCRIPTION,
CAST(CTE2.ACTIVE_CANCER_FLAG AS VARCHAR) as ACTIVE_CANCER_FLAG,
CAST(CTE2.OVRLPPNG_CANCER_FLAG AS VARCHAR) as OVERLAPPING_CANCER_FLAG,
    CTE2.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
from CTE2

union all

select
CTE2.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID,
CAST(CTE2.EVENT_CATEGORY AS VARCHAR) as EVENT_CATEGORY,
CAST(CTE2.event_desc_coll_final AS VARCHAR) as EVENT_DESCRIPTION,
CTE2.CC_COLLECTION_DATE as EVENT_START_DATE_TIME,
CTE2.FINALIZING_DTTM as EVENT_END_DATETIME,
CTE2.EVENT_DURATION_COLL_FINAL as EVENT_DURATION_MINUTES,
CAST(CTE2.MRN AS VARCHAR) as MRN,
CTE2.PAT_KEY as PATIENT_ID,
CAST(CTE2.EVENT_IDENTIFIER AS VARCHAR) as EVENT_IDENTIFIER,
CAST(CTE2.EVENT_IDENTIFIER_DESC AS VARCHAR) as EVENT_IDENTIFIER_DESCRIPTION,
CAST(CTE2.CANCER_INTRDSCPLNRY_TEAM_DESC AS VARCHAR) as CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION,
CAST(CTE2.CATEGORY AS VARCHAR) as EVENT_SUB_CATEGORY,
CAST(CTE2.ORDERING_DEPT AS VARCHAR) as EVENT_START_LOCATION,
CAST(CTE2.PERFORMING_LAB AS VARCHAR) as EVENT_END_LOCATION,
CAST(CTE2.SOURCE_TEST_REQUEST AS VARCHAR) as EVENT_PATIENT_CLASS,
CAST(CTE2.PATH_ORDER_AUTH_PROV_KEY AS VARCHAR) as EVENT_PROVIDER_ID,
CAST(CTE2.PATH_ORDER_PAYOR_KEY AS VARCHAR) as EVENT_PAYOR_ID,
CTE2.DAY_ZERO_DATE as FIRST_FINAL_VERIFIED_DATE,
CAST(CTE2.CANCER_OCCRRNC_TYPE_DESC AS VARCHAR) as CANCER_OCCURRENCE_TYPE_DESCRIPTION,
CAST(CTE2.ACTIVE_CANCER_FLAG AS VARCHAR) as ACTIVE_CANCER_FLAG,
CAST(CTE2.OVRLPPNG_CANCER_FLAG AS VARCHAR) as OVERLAPPING_CANCER_FLAG,
    CTE2.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
from CTE2

union all

select
CTE2.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID,
CAST(CTE2.EVENT_CATEGORY AS VARCHAR) as EVENT_CATEGORY,
CAST(CTE2.event_desc_exam_end_final AS VARCHAR) as EVENT_DESCRIPTION,
CTE2.EXAM_END_DTTM as EVENT_START_DATE_TIME,
CTE2.FINALIZING_DTTM as EVENT_END_DATETIME,
CTE2.EVENT_DURATION_EXAM_END_FINAL as EVENT_DURATION_MINUTES,
CAST(CTE2.MRN AS VARCHAR) as MRN,
CTE2.PAT_KEY as PATIENT_ID,
CAST(CTE2.EVENT_IDENTIFIER AS VARCHAR) as EVENT_IDENTIFIER,
CAST(CTE2.EVENT_IDENTIFIER_DESC AS VARCHAR) as EVENT_IDENTIFIER_DESCRIPTION,
CAST(CTE2.CANCER_INTRDSCPLNRY_TEAM_DESC AS VARCHAR) as CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION,
CAST(CTE2.CATEGORY AS VARCHAR) as EVENT_SUB_CATEGORY,
CAST(CTE2.ORDERING_DEPT AS VARCHAR) as EVENT_START_LOCATION,
CAST(CTE2.PERFORMING_LAB AS VARCHAR) as EVENT_END_LOCATION,
CAST(CTE2.SOURCE_TEST_REQUEST AS VARCHAR) as EVENT_PATIENT_CLASS,
CAST(CTE2.PATH_ORDER_AUTH_PROV_KEY AS VARCHAR) as EVENT_PROVIDER_ID,
CAST(CTE2.PATH_ORDER_PAYOR_KEY AS VARCHAR) as EVENT_PAYOR_ID,
CTE2.DAY_ZERO_DATE as FIRST_FINAL_VERIFIED_DATE,
CAST(CTE2.CANCER_OCCRRNC_TYPE_DESC AS VARCHAR) as CANCER_OCCURRENCE_TYPE_DESCRIPTION,
CAST(CTE2.ACTIVE_CANCER_FLAG AS VARCHAR) as ACTIVE_CANCER_FLAG,
CAST(CTE2.OVRLPPNG_CANCER_FLAG AS VARCHAR) as OVERLAPPING_CANCER_FLAG,
    CTE2.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
from CTE2

union all

select
CTE3.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID,
CAST(CTE3.EVENT_CATEGORY AS VARCHAR) as EVENT_CATEGORY,
CAST(CTE3.EVENT_DESC AS VARCHAR) as EVENT_DESCRIPTION,
CTE3.ORDER_DATETIME as EVENT_START_DATE_TIME,
CTE3.FIRST_VERIFIED_DATE as EVENT_END_DATETIME,
CTE3.EVENT_DURATION as EVENT_DURATION_MINUTES,
CAST(CTE3.MRN AS VARCHAR) as MRN,
CTE3.PAT_KEY as PATIENT_ID,
CAST(CTE3.CASE_NAME AS VARCHAR) as EVENT_IDENTIFIER,
'CASE NAME' as EVENT_IDENTIFIER_DESCRIPTION,
CAST(CTE3.CANCER_INTRDSCPLNRY_TEAM_DESC AS VARCHAR) as CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION,
CAST(CTE3.CASE_TYPE AS VARCHAR) as EVENT_SUB_CATEGORY,
CAST(CTE3.ORDERING_DEPT AS VARCHAR) as EVENT_START_LOCATION,
CAST(CTE3.PERFORMING_LAB AS VARCHAR) as EVENT_END_LOCATION,
CAST(CTE3.SOURCE_TEST_REQUEST AS VARCHAR) as EVENT_PATIENT_CLASS,
CAST(CTE3.PROVIDERID AS VARCHAR) as EVENT_PROVIDER_ID,
CAST(CTE3.PAYORID AS VARCHAR) as EVENT_PAYOR_ID,
CTE3.DAY_ZERO_DATE as FIRST_FINAL_VERIFIED_DATE,
CAST(CTE3.CANCER_OCCRRNC_TYPE_DESC AS VARCHAR) as CANCER_OCCURRENCE_TYPE_DESCRIPTION,
CAST(CTE3.ACTIVE_CANCER_FLAG AS VARCHAR) as ACTIVE_CANCER_FLAG,
CAST(CTE3.OVRLPPNG_CANCER_FLAG AS VARCHAR) as OVERLAPPING_CANCER_FLAG,
    CTE3.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
from CTE3

union all

select
CTE4.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID,
CAST(CTE4.EVENT_CATEGORY AS VARCHAR) as EVENT_CATEGORY,
CAST(CTE4.EVENT_DESC AS VARCHAR) as EVENT_DESCRIPTION,
CTE4.CT_CONTACT_DATE as EVENT_START_DATE_TIME,
CTE4.CONTACT_DATE as EVENT_END_DATETIME,
CTE4.EVENT_DURATION as EVENT_DURATION_MINUTES,
CAST(CTE4.MRN AS VARCHAR) as MRN,
CTE4.PAT_KEY as PATIENT_ID,
CAST(CTE4.EVENT_IDENTIFIER AS VARCHAR) as EVENT_IDENTIFIER,
CAST(CTE4.EVENT_IDENTIFIER_DESC AS VARCHAR) as EVENT_IDENTIFIER_DESCRIPTION,
CAST(CTE4.CANCER_INTRDSCPLNRY_TEAM_DESC AS VARCHAR) as CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION,
CAST(CTE4.CT_VISIT_TYPE AS VARCHAR) as EVENT_SUB_CATEGORY,
CAST(CTE4.ORDERING_DEPT AS VARCHAR) as EVENT_START_LOCATION,
CAST(CTE4.PERFORMING_LAB AS VARCHAR) as EVENT_END_LOCATION,
CAST(CTE4.SOURCE_TEST_REQUEST AS VARCHAR) as EVENT_PATIENT_CLASS,
CAST(CTE4.PATH_ORDER_AUTH_PROV_KEY AS VARCHAR) as EVENT_PROVIDER_ID,
CAST(CTE4.PATH_ORDER_PAYOR_KEY AS VARCHAR) as EVENT_PAYOR_ID,
CTE4.DAY_ZERO_DATE as FIRST_FINAL_VERIFIED_DATE,
CAST(CTE4.CANCER_OCCRRNC_TYPE_DESC AS VARCHAR) as CANCER_OCCURRENCE_TYPE_DESCRIPTION,
CAST(CTE4.ACTIVE_CANCER_FLAG AS VARCHAR) as ACTIVE_CANCER_FLAG,
CAST(CTE4.OVRLPPNG_CANCER_FLAG AS VARCHAR) as OVERLAPPING_CANCER_FLAG,
    CTE4.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
from CTE4

union all

select
CTE5.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID,
CAST(CTE5.EVENT_CATEGORY AS VARCHAR) as EVENT_CATEGORY,
CAST(CTE5.EVENT_DESC AS VARCHAR) as EVENT_DESCRIPTION,
CTE5.EVENT_START_DATE_TIME as EVENT_START_DATE_TIME,
CTE5.EVENT_END_DATE_TIME as EVENT_END_DATETIME,
CTE5.EVENT_DURATION as EVENT_DURATION_MINUTES,
CAST(CTE5.MRN AS VARCHAR) as MRN,
CTE5.PATIENT_KEY as PATIENT_ID,
NULL as EVENT_IDENTIFIER,
NULL as EVENT_IDENTIFIER_DESCRIPTION,
NULL as CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION,
NULL as EVENT_SUB_CATEGORY,
NULL as EVENT_START_LOCATION,
NULL as EVENT_END_LOCATION,
NULL as EVENT_PATIENT_CLASS,
NULL as EVENT_PROVIDER_ID,
NULL as EVENT_PAYOR_ID,
NULL as FIRST_FINAL_VERIFIED_DATE,
NULL as CANCER_OCCURRENCE_TYPE_DESCRIPTION,
NULL as ACTIVE_CANCER_FLAG,
NULL as OVERLAPPING_CANCER_FLAG,
    CTE5.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
from CTE5

union all

select
CTE6.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID,
CAST(CTE6.EVENT_CATEGORY AS VARCHAR) as EVENT_CATEGORY,
CAST(CTE6.EVENT_DESC AS VARCHAR) as EVENT_DESCRIPTION,
CTE6.TAKEN_TIME as EVENT_START_DATE_TIME,
CTE6.TRIAGED as EVENT_END_DATETIME,
CTE6.EVENT_DURATION as EVENT_DURATION_MINUTES,
CAST(CTE6.MRN AS VARCHAR) as MRN,
CTE6.PAT_KEY as PATIENT_ID,
CAST(CTE6.EVENT_IDENTIFIER AS VARCHAR) as EVENT_IDENTIFIER,
CAST(CTE6.EVENT_IDENTIFIER_DESC AS VARCHAR) as EVENT_IDENTIFIER_DESCRIPTION,
CAST(CTE6.CANCER_INTRDSCPLNRY_TEAM_DESC AS VARCHAR) as CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION,
CAST(CTE6.TREATMENT_TYPE AS VARCHAR) as EVENT_SUB_CATEGORY,
CAST(CTE6.ORDERING_DEPT AS VARCHAR) as EVENT_START_LOCATION,
CAST(CTE6.PERFORMING_LAB AS VARCHAR) as EVENT_END_LOCATION,
CAST(CTE6.SOURCE_TEST_REQUEST AS VARCHAR) as EVENT_PATIENT_CLASS,
CAST(CTE6.PATH_ORDER_AUTH_PROV_KEY AS VARCHAR) as EVENT_PROVIDER_ID,
CAST(CTE6.PATH_ORDER_PAYOR_KEY AS VARCHAR) as EVENT_PAYOR_ID,
CTE6.DAY_ZERO_DATE as FIRST_FINAL_VERIFIED_DATE,
CAST(CTE6.CANCER_OCCRRNC_TYPE_DESC AS VARCHAR) as CANCER_OCCURRENCE_TYPE_DESCRIPTION,
CAST(CTE6.ACTIVE_CANCER_FLAG AS VARCHAR) as ACTIVE_CANCER_FLAG,
CAST(CTE6.OVRLPPNG_CANCER_FLAG AS VARCHAR) as OVERLAPPING_CANCER_FLAG,
    CTE6.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
from CTE6

union all

select
CTE7.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID,
CAST(CTE7.EVENT_CATEGORY AS VARCHAR) as EVENT_CATEGORY,
CAST(CTE7.EVENT_DESC AS VARCHAR) as EVENT_DESCRIPTION,
CTE7.CONTACT_DATE as EVENT_START_DATE_TIME,
CTE7.TRIAGED as EVENT_END_DATETIME,
CTE7.EVENT_DURATION as EVENT_DURATION_MINUTES,
CAST(CTE7.MRN AS VARCHAR) as MRN,
CTE7.PAT_KEY as PATIENT_ID,
CAST(CTE7.EVENT_IDENTIFIER AS VARCHAR) as EVENT_IDENTIFIER,
CAST(CTE7.EVENT_IDENTIFIER_DESC AS VARCHAR) as EVENT_IDENTIFIER_DESCRIPTION,
CAST(CTE7.CANCER_INTRDSCPLNRY_TEAM_DESC AS VARCHAR) as CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION,
CAST(CTE7.VISIT_TYPE AS VARCHAR) as EVENT_SUB_CATEGORY,
CAST(CTE7.ORDERING_DEPT AS VARCHAR) as EVENT_START_LOCATION,
CAST(CTE7.PERFORMING_LAB AS VARCHAR) as EVENT_END_LOCATION,
CAST(CTE7.SOURCE_TEST_REQUEST AS VARCHAR) as EVENT_PATIENT_CLASS,
CAST(CTE7.PROV_ID AS VARCHAR) as EVENT_PROVIDER_ID,
CAST(CTE7.PAYOR_ID AS VARCHAR) as EVENT_PAYOR_ID,
CTE7.DAY_ZERO_DATE as FIRST_FINAL_VERIFIED_DATE,
CAST(CTE7.CANCER_OCCRRNC_TYPE_DESC AS VARCHAR) as CANCER_OCCURRENCE_TYPE_DESCRIPTION,
CAST(CTE7.ACTIVE_CANCER_FLAG AS VARCHAR) as ACTIVE_CANCER_FLAG,
CAST(CTE7.OVRLPPNG_CANCER_FLAG AS VARCHAR) as OVERLAPPING_CANCER_FLAG,
    CTE7.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
from CTE7

union all

select
CTE8.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID,
CAST(CTE8.EVENT_CATEGORY AS VARCHAR) as EVENT_CATEGORY,
CAST(CTE8.EVENT_DESC AS VARCHAR) as EVENT_DESCRIPTION,
CTE8.TAKEN_TIME as EVENT_START_DATE_TIME,
CTE8.TRIAGED as EVENT_END_DATETIME,
CTE8.EVENT_DURATION as EVENT_DURATION_MINUTES,
CAST(CTE8.MRN AS VARCHAR) as MRN,
CTE8.PAT_KEY as PATIENT_ID,
CAST(CTE8.EVENT_IDENTIFIER AS VARCHAR) as EVENT_IDENTIFIER,
CAST(CTE8.EVENT_IDENTIFIER_DESC AS VARCHAR) as EVENT_IDENTIFIER_DESCRIPTION,
CAST(CTE8.CANCER_INTRDSCPLNRY_TEAM_DESC AS VARCHAR) as CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION,
CAST(CTE8.TREATMENT_TYPE AS VARCHAR) as EVENT_SUB_CATEGORY,
CAST(CTE8.ORDERING_DEPT AS VARCHAR) as EVENT_START_LOCATION,
CAST(CTE8.PERFORMING_LAB AS VARCHAR) as EVENT_END_LOCATION,
CAST(CTE8.SOURCE_TEST_REQUEST AS VARCHAR) as EVENT_PATIENT_CLASS,
CAST(CTE8.PATH_ORDER_AUTH_PROV_KEY AS VARCHAR) as EVENT_PROVIDER_ID,
CAST(CTE8.PATH_ORDER_PAYOR_KEY AS VARCHAR) as EVENT_PAYOR_ID,
CTE8.DAY_ZERO_DATE as FIRST_FINAL_VERIFIED_DATE,
CAST(CTE8.CANCER_OCCRRNC_TYPE_DESC AS VARCHAR) as CANCER_OCCURRENCE_TYPE_DESCRIPTION,
CAST(CTE8.ACTIVE_CANCER_FLAG AS VARCHAR) as ACTIVE_CANCER_FLAG,
CAST(CTE8.OVRLPPNG_CANCER_FLAG AS VARCHAR) as OVERLAPPING_CANCER_FLAG,
    CTE8.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
from CTE8

union all

select
union_filter.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID,
CAST(union_filter.EVENT_CATEGORY AS VARCHAR) as EVENT_CATEGORY,
CAST(union_filter.EVENT_DESC AS VARCHAR) as EVENT_DESCRIPTION,
union_filter.CASE_REQUEST_ORDER_DATETIME as EVENT_START_DATE_TIME,
union_filter.PROCEDURE_FINISHED_DTTM as EVENT_END_DATETIME,
union_filter.EVENT_DURATION as EVENT_DURATION_MINUTES,
CAST(union_filter.MRN AS VARCHAR) as MRN,
union_filter.PAT_KEY as PATIENT_ID,
CAST(union_filter.EVENT_IDENTIFIER AS VARCHAR) as EVENT_IDENTIFIER,
CAST(union_filter.EVENT_IDENTIFIER_DESC AS VARCHAR) as EVENT_IDENTIFIER_DESCRIPTION,
CAST(union_filter.CANCER_INTRDSCPLNRY_TEAM_DESC AS VARCHAR) as CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION,
CAST(union_filter.TREATMENT_TYPE AS VARCHAR) as EVENT_SUB_CATEGORY,
CAST(union_filter.ORDERING_DEPT AS VARCHAR) as EVENT_START_LOCATION,
CAST(union_filter.PERFORMING_LAB AS VARCHAR) as EVENT_END_LOCATION,
CAST(union_filter.SOURCE_TEST_REQUEST AS VARCHAR) as EVENT_PATIENT_CLASS,
CAST(union_filter.PATH_ORDER_AUTH_PROV_KEY AS VARCHAR) as EVENT_PROVIDER_ID,
CAST(union_filter.PATH_ORDER_PAYOR_KEY AS VARCHAR) as EVENT_PAYOR_ID,
union_filter.DAY_ZERO_DATE as FIRST_FINAL_VERIFIED_DATE,
CAST(union_filter.CANCER_OCCRRNC_TYPE_DESC AS VARCHAR) as CANCER_OCCURRENCE_TYPE_DESCRIPTION,
CAST(union_filter.ACTIVE_CANCER_FLAG AS VARCHAR) as ACTIVE_CANCER_FLAG,
CAST(union_filter.OVRLPPNG_CANCER_FLAG AS VARCHAR) as OVERLAPPING_CANCER_FLAG,
    union_filter.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
from union_filter where seq=1

union all

select
CTE10.PAT_CANCER_COHORT_ID_SK as PAT_CANCER_COHORT_ID,
CAST(CTE10.EVENT_CATEGORY AS VARCHAR) as EVENT_CATEGORY,
CAST(CTE10.EVENT_DESC AS VARCHAR) as EVENT_DESCRIPTION,
CTE10.TREATMENT_SIGNED_DATETIME as EVENT_START_DATE_TIME,
CTE10.TAKEN_TIME as EVENT_END_DATETIME,
CTE10.EVENT_DURATION as EVENT_DURATION_MINUTES,
CAST(CTE10.MRN AS VARCHAR) as MRN,
CTE10.PAT_KEY as PATIENT_ID,
CAST(CTE10.EVENT_IDENTIFIER AS VARCHAR) as EVENT_IDENTIFIER,
CAST(CTE10.EVENT_IDENTIFIER_DESC AS VARCHAR) as EVENT_IDENTIFIER_DESCRIPTION,
CAST(CTE10.CANCER_INTRDSCPLNRY_TEAM_DESC AS VARCHAR) as CANCER_INTERDISCIPLINARY_TEAM_DESCRIPTION,
CAST(CTE10.TREATMENT_TYPE AS VARCHAR) as EVENT_SUB_CATEGORY,
CAST(CTE10.ORDERING_DEPT AS VARCHAR) as EVENT_START_LOCATION,
CAST(CTE10.PERFORMING_LAB AS VARCHAR) as EVENT_END_LOCATION,
CAST(CTE10.SOURCE_TEST_REQUEST AS VARCHAR) as EVENT_PATIENT_CLASS,
CAST(CTE10.PATH_ORDER_AUTH_PROV_KEY AS VARCHAR) as EVENT_PROVIDER_ID,
CAST(CTE10.PATH_ORDER_PAYOR_KEY AS VARCHAR) as EVENT_PAYOR_ID,
CTE10.DAY_ZERO_DATE as FIRST_FINAL_VERIFIED_DATE,
CAST(CTE10.CANCER_OCCRRNC_TYPE_DESC AS VARCHAR) as CANCER_OCCURRENCE_TYPE_DESCRIPTION,
CAST(CTE10.ACTIVE_CANCER_FLAG AS VARCHAR) as ACTIVE_CANCER_FLAG,
CAST(CTE10.OVRLPPNG_CANCER_FLAG AS VARCHAR) as OVERLAPPING_CANCER_FLAG,
    CTE10.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
    
from CTE10
)

select *, COALESCE(
        (select max(CANCER_TIMELINE_EVENTS_ID) from {{ source('helix_analytics_de_proj_cdw','FACT_CANCER_TIMELINE_EVENT')}}), 0
    ) + row_number() over (order by PAT_CANCER_COHORT_ID) as CANCER_TIMELINE_EVENTS_ID,
    'EPIC' as DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
from union_final
    
{% if is_incremental() %}
    where   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        