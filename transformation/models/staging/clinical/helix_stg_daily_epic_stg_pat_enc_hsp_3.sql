--Model to load incremental data from STG_PAT_ENC_HSP_3

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PAT_ENC_HSP_3',
    unique_key='NativeInpatientEncounterTypeID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_PAT_ENC_HSP'), 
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

with 
--CDC
MIN_LAST_MODFD_TM as(
select min(LAST_MODIFIED_DATE) as LAST_MODIFIED_DATE from (
select max(LAST_MODIFIED_DATE) as LAST_MODIFIED_DATE from {{ source("helix_analytics_de_proj_raw", "RAW_PAT_ENC_HSP") }}
union 
select max(LAST_MODIFIED_DATE) as LAST_MODIFIED_DATE from {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_ADT") }}
)
)

select  
enc1.PAT_ENC_CSN_ID as NativeInpatientID,
pat.PAT_MRN_ID as MRN,
enc1.PAT_ID as NativePatientID,
enc1.HSP_ACCOUNT_ID as NativeAcctNumID,
enc1.INP_ADM_DATE as Admitted,
enc1.HOSP_DISCH_TIME as Discharged,
fip.inp_LENGTH_OF_STAY as LOS,
CASE WHEN drg.DRG_NUMBER like 'MS%' THEN SUBSTR(drg.DRG_NUMBER, 3) END as NativeDRGID,
NVL(enc1.HOSP_SERV_C, pa.PAT_SERVICE_C) as NativeServiceID,
enc1.HOSPITAL_AREA_ID as NativeFacilityID,
enc1.DISCH_DISP_C as NativeDispositionID,
NVL(fip.PAT_AGE_YEARS_AT_ADMISSION, 0) as Age,
pat.BIRTH_DATE,
acct.PRIMARY_PLAN_ID as NativeInsuranceID,
acct.PRIMARY_PAYOR_ID as NativePayorID,
enc1.ADMISSION_PROV_ID as NativeAdmitAttendID,
enc1.ADMIT_SOURCE_C as NativeAdmitSourceID,
fip.DISCH_ATND_PROV_ID as NativeAttendID,
adt_disch.DEPARTMENT_ID as NativeDischNSID,
enc1.HOSP_ADMSN_TYPE_C as NativeAdmitPriorityID,
adt_adm.PAT_SERVICE_C as NativeAdmitServiceID,
adt_adm.DEPARTMENT_ID as NativeAdmitNSID,
enc1.ADT_PAT_CLASS_C as NativeInpatientEncounterTypeID,
acct.ACCT_CLASS_HA_C as NativeAcctSubTypeID,
enc1.CHIEF_COMPLAINT_C,
rsn.ENC_REASON_ID,
lkrsn.REASON_VISIT_NAME as ChiefComplaint,
acct.BIRTH_WEIGHT as BirthWeight,
adt_adm_dep.PARENT_HOSP_ID as NativeAdmitFaciity,
h2.ADM_SRC_POS_ID,
h2.DIS_DEST_POS_ID,
acct.coverage_id as coverage_id,
penc2.PRIMARY_TEAM_ID,
enc1.ACUITY_LEVEL_C as NATIVE_ACUITY_LEVEL_ID,
'EPIC' AS DATA_SOURCE_NAME,
enc1.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

from {{ source("helix_analytics_de_proj_raw", "RAW_PAT_ENC_HSP") }} enc1 
LEFT JOIN {{ source("helix_analytics_de_proj_raw", "RAW_PAT_ENC_HSP_2") }} h2 ON h2.PAT_ENC_CSN_ID=enc1.PAT_ENC_CSN_ID

inner join {{ source("helix_analytics_de_proj_raw", "RAW_PATIENT") }} pat on enc1.PAT_ID = pat.PAT_ID
inner join {{ source("helix_analytics_de_proj_raw", "RAW_PATIENT_3") }} p3 on pat.PAT_ID = p3.PAT_ID
and p3.IS_TEST_PAT_YN = 'N'
left join  {{ source("helix_analytics_de_proj_raw", "RAW_F_IP_HSP_ADMISSION") }} fip on enc1.PAT_ENC_CSN_ID = fip.PAT_ENC_CSN_ID
inner join {{ source("helix_analytics_de_proj_raw", "RAW_HSP_ACCOUNT") }} acct on enc1.HSP_ACCOUNT_ID = acct.HSP_ACCOUNT_ID
left join {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_DRG") }} drg on acct.FINAL_DRG_ID  = drg.DRG_ID
left join {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_ADT") }} adt_disch on enc1.DIS_EVENT_ID = adt_disch.EVENT_ID
AND adt_disch.DELETE_TIME IS NULL
inner join {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_ADT") }} adt_adm 
  on adt_adm.PAT_ENC_CSN_ID = enc1.PAT_ENC_CSN_ID 
  and adt_adm.DELETE_TIME IS NULL
  and  enc1.INP_ADM_EVENT_ID = adt_adm.event_id

left join {{ source("helix_analytics_de_proj_raw", "RAW_PAT_ENC_RSN_VISIT") }} rsn    ON enc1.PAT_ENC_CSN_ID = rsn.PAT_ENC_CSN_ID AND rsn.LINE = 1
left join {{ source("helix_analytics_de_proj_raw", "RAW_CL_RSN_FOR_VISIT") }} lkrsn   on rsn.ENC_REASON_ID = lkrsn.Reason_VISIT_ID
left join {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_DEP_3") }} adt_adm_dep on adt_adm_dep.DEPARTMENT_ID  = adt_adm.DEPARTMENT_ID  
left join {{ source("helix_analytics_de_proj_raw", "RAW_PEND_ACTION") }} pa on enc1.PAT_ENC_CSN_ID = pa.PAT_ENC_CSN_ID  and is_deleted_yn = 'N' and pend_event_type_c = 3
left join {{ source("helix_analytics_de_proj_raw", "RAW_PAT_ENC_2") }} penc2 on  enc1.pat_enc_csn_id = penc2.pat_enc_csn_id -- 2/2/2017
left join 
(
select enc1.PAT_ENC_CSN_ID from {{ source("helix_analytics_de_proj_raw", "RAW_PAT_ENC_HSP") }} enc1 
inner join {{ source("helix_analytics_de_proj_raw", "RAW_PATIENT") }} pat on enc1.PAT_ID = pat.PAT_ID
inner join {{ source("helix_analytics_de_proj_raw", "RAW_PATIENT_3") }} p3 on pat.PAT_ID = p3.PAT_ID
and p3.IS_TEST_PAT_YN = 'N'
inner join {{ source("helix_analytics_de_proj_raw", "RAW_HSP_ACCOUNT") }} acct on enc1.HSP_ACCOUNT_ID = acct.HSP_ACCOUNT_ID
inner join {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_ADT") }} adt_adm 
  on adt_adm.PAT_ENC_CSN_ID = enc1.PAT_ENC_CSN_ID 
  and adt_adm.DELETE_TIME IS NULL
  and
  (
  adt_adm.FIRST_IP_IN_IP_YN = 'Y'
  OR ( adt_adm.department_ID = 10200055 -- K2
  and  enc1.INP_ADM_EVENT_ID = adt_adm.event_id
  )
)
where 
(enc1.HOSP_DISCH_TIME is null or enc1.HOSP_DISCH_TIME >= to_date('01/30/2016 00:00:00','mm/dd/yyyy hh24:mi:ss'))
and ACCT_BASECLS_HA_C =  1
and enc1.INP_ADM_DATE is not null
and enc1.HOSP_ADMSN_TIME  is not NULL
and ADT_PATIENT_STAT_C <> 6
) x on enc1.PAT_ENC_CSN_ID = x.PAT_ENC_CSN_ID

WHERE x.PAT_ENC_CSN_ID is null
and
(enc1.HOSP_DISCH_TIME is null or enc1.HOSP_DISCH_TIME >= to_date('01/30/2016 00:00:00','mm/dd/yyyy hh24:mi:ss'))
and ACCT_BASECLS_HA_C =  1
and enc1.INP_ADM_DATE is not null
and enc1.HOSP_ADMSN_TIME  is not NULL
and ADT_PATIENT_STAT_C <> 6

{% if is_incremental() %}
    --CDC criteria
    and enc1.LAST_MODIFIED_DATE > (select COALESCE(max(STG_PAT_ENC_HSP_3.LAST_MODIFIED_DATE), '1900-01-01') from {{this}}) and enc1.LAST_MODIFIED_DATE <= (SELECT LAST_MODIFIED_DATE FROM MIN_LAST_MODFD_TM)
    and adt_disch.LAST_MODIFIED_DATE > (select COALESCE(max(STG_PAT_ENC_HSP_3.LAST_MODIFIED_DATE), '1900-01-01') from {{this}}) and adt_disch.LAST_MODIFIED_DATE <= (SELECT LAST_MODIFIED_DATE FROM MIN_LAST_MODFD_TM)
    and adt_adm.LAST_MODIFIED_DATE > (select COALESCE(max(STG_PAT_ENC_HSP_3.LAST_MODIFIED_DATE), '1900-01-01') from {{this}}) and adt_adm.LAST_MODIFIED_DATE <= (SELECT LAST_MODIFIED_DATE FROM MIN_LAST_MODFD_TM)
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}