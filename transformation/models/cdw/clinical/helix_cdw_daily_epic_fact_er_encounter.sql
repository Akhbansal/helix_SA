--Model to load incremental data from FACT_ER_ENCOUNTER
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='FACT_ER_ENCOUNTER',
    unique_key=['NATIVE_ER_VISIT_ID'],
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
 
 

WITH ERVISITS_SQ AS 
(
    SELECT 
    DISTINCT enc.PAT_ENC_CSN_ID AS NativeErVisitID
    , enc.HSP_ACCOUNT_ID AS NativeAcctNumID
    , pat.PAT_MRN_ID AS NativeMRN
    , enc.PAT_ID AS NativePatientID
    , NVL(enc.ADT_ARRIVAL_TIME, enc.EMER_ADM_DATE) AS ArrivalDateTime
    , NVL(edstat.PAT_STATUS_TIME, enc.ADT_ARRIVAL_TIME) AS Triaged
    , enc.MU_HOSP_ADMSN_TIME AS SeenByMD 
    , enc.ED_DEPARTURE_TIME AS Discharged
    , penc.SIGN_IN_TIME AS RegistrationDateTime
    , enc.ED_DISPOSITION_C AS NativeDispositionID
    , enc.ACUITY_LEVEL_C AS NativePriorityID
    , dep.REV_LOC_ID AS NativeFacilityID
    , adt.DEPARTMENT_ID AS NativeChargeLocationID
    , acct.PRIMARY_PLAN_ID AS NativeInsuranceID
    , enc.BILL_ATTEND_PROV_ID AS NativeBillingProviderID
    , CASE 
    WHEN mom.PAT_ENC_CSN_ID IS NOT NULL
    THEN 'LD'
    WHEN enc.DEPARTMENT_ID IN (10202011, 10501154)
    OR DATEDIFF(year, pat.BIRTH_DATE, enc.ADT_ARRIVAL_TIME) <= 21
    THEN 'PEDS'
    ELSE 'ADULT'
    END AS NativeErEncounterTypeID
    , hsp2.ADM_SRC_POS_ID AS NativeReferralAgencyID
    , enc.MEANS_OF_ARRV_C AS NativeArrivalModeID
    , hsp2.DIS_DEST_POS_ID AS NativeDischReferralAgencyID
    , SUBSCR_NUM AS NativeInsurancePolicyNum
    , enc.ED_AREA_OF_CARE_ID AS NativeErArea
    , rsn.ENC_REASON_ID AS ChiefComplaintPtr
    --, rsn.ENC_REASON_NAME AS ChiefComplaint                                             -- 2/4/2021 JF
    , cl.REASON_VISIT_NAME  AS ChiefComplaint                                              --- 2/4/2021 John Foroglou.  ChiefComplaint changes.
    , CAST(DATEDIFF(minute, enc.ADT_ARRIVAL_TIME, enc.MU_HOSP_ADMSN_TIME) AS INT) AS WaitMinutes
    , enc.CONTACT_DATE AS SourceDate
    , enc.DISCH_DISP_C AS NativeHspEncDispositionID
    , enc.ED_EPISODE_ID as NativeEpisodeID
    , enc.EMER_ADM_DATE as ErAdmissionDT
    , arv.EVENT_TIME as ArrivalEventDT
    --, arv.EVENT_DEPT_ID as NativeArrivalEventDeptID
    --, arvLD.EVENT_DEPT_ID as LDNativeArrivalEventDeptID
    -- iif(isnull(arvLD.EVENT_DEPT_ID), arv.EVENT_DEPT_ID, arvLD.EVENT_DEPT_ID)
    
    , CASE WHEN arvLD.EVENT_DEPT_ID IS NULL THEN arv.EVENT_DEPT_ID ELSE arvLD.EVENT_DEPT_ID END AS NativeArrivalEventDeptID
    ,'EPIC' AS SourceSystem
    , enc.ADT_ARRIVAL_TIME as ADT_ARRIVAL_TIME
	, COALESCE(enc.LAST_MODIFIED_DATE, enc.CONTACT_DATE, CURRENT_TIMESTAMP) AS LAST_MODIFIED_DATE
    FROM {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc
    INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT') }} pat ON enc.PAT_ID = pat.PAT_ID

    INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT_3') }} p3 ON pat.PAT_ID = p3.PAT_ID
    AND p3.IS_TEST_PAT_YN = 'N'
    --JOIN        CLARITY_DEP dep ON          enc.DEPARTMENT_ID = dep.DEPARTMENT_ID
    INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} acct ON enc.HSP_ACCOUNT_ID = acct.HSP_ACCOUNT_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP_2') }} hsp2 ON enc.PAT_ENC_CSN_ID = hsp2.PAT_ENC_CSN_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_COVERAGE') }} cvg ON acct.COVERAGE_ID = cvg.COVERAGE_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_raw_bkp','RAW_ZC_CHIEF_COMPLAINT') }} comp ON enc.CHIEF_COMPLAINT_C = comp.CHIEF_COMPLAINT_C
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_RSN_VISIT') }} rsn ON rsn.PAT_ENC_CSN_ID = enc.PAT_ENC_CSN_ID
    AND rsn.Line = 1
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CL_RSN_FOR_VISIT') }} cl on rsn.ENC_REASON_ID = cl.REASON_VISIT_ID                          --- 2/4/2021 John Foroglou.  ChiefComplaint changes.
    INNER JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC') }} penc ON enc.PAT_ENC_CSN_ID = penc.PAT_ENC_CSN_ID
    LEFT JOIN (
    SELECT PAT_ENC_CSN_ID
    , MAX(PAT_STATUS_TIME) AS PAT_STATUS_TIME
    FROM {{ source('helix_analytics_de_proj_raw','RAW_ED_PAT_STATUS') }}
    WHERE ED_PAT_STATUS_C = 25
    GROUP BY PAT_ENC_CSN_ID
    ) edstat ON edstat.PAT_ENC_CSN_ID = enc.PAT_ENC_CSN_ID
    -- LEFT JOIN $$clrmmcust_schema.CDC_PAT_ENC_HSP cr ON cr.PAT_ENC_CSN_ID = to_char(enc.PAT_ENC_CSN_ID)
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_LD_MOM_CHILD') }} mom ON enc.PAT_ENC_CSN_ID = mom.PAT_ENC_CSN_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt ON adt.EVENT_ID = enc.ADM_EVENT_ID
    AND adt.EVENT_TYPE_C = 1
    AND adt.PAT_CLASS_C = 103
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_DEP') }} dep ON adt.DEPARTMENT_ID = dep.DEPARTMENT_ID
    LEFT JOIN
    (
    select  pat_ev.pat_enc_csn_id, 
    ev.EVENT_DEPT_ID,
    ev.event_id,
    ev.line,
    ev.event_time,
    rank() over (partition by  pat_ev.pat_enc_csn_id order by pat_ev.pat_enc_csn_id, line ) as Rank
    from
    {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_PAT_INFO') }} pat_ev
    inner join {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_EVENT_INFO') }} ev
    on pat_ev.event_id = ev.event_id
    where event_type = 50 -- 'Patient arrived in ED'
    and event_status_c is null -- active records
    ) arv
    on enc.pat_enc_csn_id = arv.pat_enc_csn_id
    and arv.Rank = 1
    LEFT JOIN
    (
    select  pat_evL.pat_enc_csn_id, 
    evL.EVENT_DEPT_ID,
    evL.event_id,
    evL.line,
    evL.event_time,
    rank() over (partition by  pat_evL.pat_enc_csn_id order by pat_evL.pat_enc_csn_id, line ) as Rank
    from
    {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_PAT_INFO') }} pat_evL
    inner join {{ source('helix_analytics_de_proj_raw','RAW_ED_IEV_EVENT_INFO') }} evL
    on pat_evL.event_id = evL.event_id
    where evL.event_type = 150 -- 'Patient arrived in L&D'
    and evL.event_status_c is null -- active records
    ) arvLD
    on-- enc.pat_enc_csn_id = arvLD.pat_enc_csn_id
    --and 
    arv.event_id = arvLD.event_id
    and arvLD.Rank = 1
    WHERE     
    (
    enc.EMER_ADM_DATE  IS NOT NULL 
    OR 
    (
    enc.ADT_ARRIVAL_TIME is not null
    and 
    arv.EVENT_TIME is not null
    )
    )
    --AND ENC.PAT_ID = 'Z2757437'
   
)


,FETCH_ERVISITS_MRN AS 
    (
        SELECT 
        	CASE WHEN MergeMRN1.NEWMRN IS NOT NULL THEN LTRIM(RTRIM(MergeMRN1.NEWMRN)) 
          
        	     ELSE LTRIM(RTRIM(ERVISITS_SQ_1.NativeMRN)) END AS LKP_MRN_ID
        FROM ERVISITS_SQ ERVISITS_SQ_1
     
         LEFT JOIN {{ source('helix_analytics_de_proj_stg','STG_MERGEMRN') }} MergeMRN1 ON ERVISITS_SQ_1.NativeMRN = MergeMRN1.OLDMRN 
    ),
FETCH_ERVISITS_MAPPLET AS 
    (
        SELECT 
        Patients1.PATIENT_ID_SK AS PatientID
        ,to_date(Patients1.DATE_OF_BIRTH) AS DOB
        ,Patients1.MRN AS MRN 
        FROM FETCH_ERVISITS_MRN FETCH_ERVISITS_MRN1
        LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT') }} Patients1 ON FETCH_ERVISITS_MRN1.LKP_MRN_ID = Patients1.MRN
    )
    

,ERVISITS_EXP1 AS
(
    SELECT 
    ERVISITS_SQ_1.NativeErVisitID AS NativeErVisitID
    ,ERVISITS_SQ_1.NativeAcctNumID AS NativeAcctNumID
    ,ERVISITS_SQ_1.NativeMRN AS NativeMRN
    ,ERVISITS_SQ_1.NativePatientID AS NativePatientID
    ,ERVISITS_SQ_1.ArrivalDateTime AS ArrivalDateTime
    ,ERVISITS_SQ_1.Triaged AS Triaged
    ,ERVISITS_SQ_1.SeenByMD AS SeenByMD
    ,ERVISITS_SQ_1.Discharged AS Discharged
    ,ERVISITS_SQ_1.RegistrationDateTime AS RegistrationDateTime
    ,ERVISITS_SQ_1.NativeDispositionID AS NativeDispositionID
    ,ERVISITS_SQ_1.NativePriorityID AS NativePriorityID
    ,ERVISITS_SQ_1.NativeFacilityID AS NativeFacilityID
    ,ERVISITS_SQ_1.NativeChargeLocationID AS NativeChargeLocationID
    ,ERVISITS_SQ_1.NativeInsuranceID AS NativeInsuranceID
    ,ERVISITS_SQ_1.NativeBillingProviderID AS NativeBillingProviderID
    ,ERVISITS_SQ_1.NativeErEncounterTypeID AS NativeErEncounterTypeID
   
    ,ERVISITS_SQ_1.NativeReferralAgencyID AS NativeReferralAgencyID
    ,ERVISITS_SQ_1.NativeArrivalModeID AS NativeArrivalModeID
    ,ERVISITS_SQ_1.NativeDischReferralAgencyID AS NativeDischReferralAgencyID
    ,ERVISITS_SQ_1.NativeInsurancePolicyNum AS NativeInsurancePolicyNum
    ,ERVISITS_SQ_1.NativeErArea AS NativeErAreaID
    ,ERVISITS_SQ_1.ChiefComplaintPtr AS ChiefComplaintPtr
    ,ERVISITS_SQ_1.ChiefComplaint AS ChiefComplaint                                              --- 2/4/2021 John Foroglou.  ChiefComplaint changes.
    ,ERVISITS_SQ_1.WaitMinutes AS WaitMinutes
    ,FETCH_ERVISITS_MAPPLET1.PatientID AS PatientID
    ,FETCH_ERVISITS_MAPPLET1.MRN AS MRN
    ,FETCH_ERVISITS_MAPPLET1.DOB AS DOB
    ,LookupInsurance1.INSURANCE_ID AS lkp_InsuranceID
    -- iif(lkp_FacilityMasterID=457, 1, lkp_FacilityMasterID)
    ,CASE WHEN LookupFacilityMaster1.FACILITY_ID_SK=457 THEN 1 ELSE LookupFacilityMaster1.FACILITY_ID_SK END AS o_lkp_FacilityMasterID
    ,LookupDepartment2.DEPARTMENT_ID_SK as lkp_DeptId
    ,XWalkProvidersEpic1.XWALK_PROVIDERS_EPIC_ID AS lkp_ProviderId
    ,XwalkEpicErPriority1.PRIORITY_ID AS lkp_PriorityID
    ,XwalkEPICErDispostion1.DISPOSITION_ID AS lkp_ERDISPOSITIONID
    
    ,LookupReferralAgency1.ReferralAgencyID AS lkp_ReferralAgencyID
    
    ,LookupReferralAgency1.REFERRALAGENCYDESC AS lkp_REFERRALAGENCYDESC
    ,LookupErArrivalMode1.ArrivalModeID AS lkp_ArrivalModeID
    ,LookupErArrivalMode1.ARRIVALMODEDESC AS lkp_ARRIVALMODEDESC
    -- iif(not isnull(lkp_DischReferralAgencyID),lkp_DischReferralAgencyID,iif(isnull(lkp_DischReferralAgencyID) and isnull(NativeDischReferralAgencyID),-1,0))
    ,LookupReferralAgency2.REFERRAL_AGENCY_ID_SK AS lkp_DischReferralAgencyID
    ,CASE WHEN LookupReferralAgency1.ReferralAgencyID IS NOT NULL THEN LookupReferralAgency1.ReferralAgencyID
          WHEN LookupReferralAgency1.ReferralAgencyID IS NULL AND ERVISITS_SQ_1.NativeDischReferralAgencyID IS NULL THEN -1 ELSE 0 END AS o_DischReferralAgencyID
    ,LookupInsurance1.IPA_ID AS lkp_IpaID
    -- ,IIF(NOT ISNULL(lkp_IpaID),lkp_IpaID,2)
    ,CASE WHEN LookupInsurance1.IPA_ID IS NOT NULL THEN LookupInsurance1.IPA_ID ELSE 2 END AS o_IpaID
    ,LookupInsurance1.NATIVE_IPA_ID AS lkp_NativeIpaID
    ,floor(MONTHS_BETWEEN(ERVISITS_SQ_1.ArrivalDateTime, to_date(FETCH_ERVISITS_MAPPLET1.DOB)) / 12) AS o_AGE 
	
	
    ,DATEDIFF(day, FETCH_ERVISITS_MAPPLET1.DOB, ERVISITS_SQ_1.ArrivalDateTime) AS o_AGEDAYS
    ,LookupErEncounterType1.ENCOUNTER_TYPE_ID_SK AS lkp_ErEncounterTypeID
    ,LookupErEncounterType1.ENCOUNTER_TYPE_DESCRIPTION AS lkp_ErEncounterTypeDesc
    ,ErVisits1.Native_Er_Visit_ID AS lkp_NativeErVisitID
    ,ERVISITS_SQ_1.SourceDate AS SourceDate
    ,ErVisits1.ER_VISIT_ID_SK AS lkp_ErVisitID
    ,LookupErArea1.ER_AREA_ID_SK AS lkp_ErAreaID
    ,LookupErArea1.ER_AREA_DESCRIPTION AS lkp_ERAreaDesc
    ,ERVISITS_SQ_1.NativeHspEncDispositionID AS NativeHspEncDispositionID
    ,XwalkEPICDisposition1.DISPOSITION_ID AS lkp_HspEncDispositionID
    ,ERVISITS_SQ_1.NativeEpisodeID as NativeEpisodeID
    ,ERVISITS_SQ_1.ErAdmissionDT as ErAdmissionDT
    ,ERVISITS_SQ_1.ArrivalEventDT as ArrivalEventDT
    ,ERVISITS_SQ_1.NativeArrivalEventDeptID AS o_NativeArrivalEventDeptID
    ,LookupDepartment1.DEPARTMENT_ID_SK AS ArrivalEventDeptID
    ,LookupDepartment1.NATIVE_REVENUE_LOCATION_ID AS NativeArrivalFacilityID
    ,LookupDepartment1.REVENUE_LOCATION_ID AS ArrivalEventFacilityID
  
    ,ERVISITS_SQ_1.ADT_ARRIVAL_TIME as ADT_ARRIVAL_TIME
	,COALESCE(ERVISITS_SQ_1.LAST_MODIFIED_DATE, CURRENT_TIMESTAMP) AS LAST_MODIFIED_DATE

    FROM ERVISITS_SQ ERVISITS_SQ_1 
    LEFT JOIN FETCH_ERVISITS_MAPPLET FETCH_ERVISITS_MAPPLET1 ON ERVISITS_SQ_1.NativeMRN = FETCH_ERVISITS_MAPPLET1.MRN
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_INSURANCE') }} LookupInsurance1 ON TO_CHAR(ERVISITS_SQ_1.NativeInsuranceID)  = TO_CHAR(LookupInsurance1.NATIVE_INSURANCE_ID)
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_FACILITY') }} LookupFacilityMaster1 ON TO_CHAR(ERVISITS_SQ_1.NativeFacilityID) = TO_CHAR(LookupFacilityMaster1.NATIVE_FACILITY_ID)
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT') }} LookupDepartment2 ON ERVISITS_SQ_1.NativeChargeLocationID = LookupDepartment2.NATIVE_DEPARTMENT_ID 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PROVIDERS') }} XWalkProvidersEpic1 ON ERVISITS_SQ_1.NativeBillingProviderID = XWalkProvidersEpic1.NATIVE_PROVIDER_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_ER_PRIORITY') }}  XwalkEpicErPriority1 ON ERVISITS_SQ_1.NativePriorityID = XwalkEpicErPriority1.ACUITY_LEVEL_C 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_ER_DISPOSITION') }} XwalkEPICErDispostion1 ON ERVISITS_SQ_1.NativeDispositionID = XwalkEPICErDispostion1.ER_DISPOSITION_C
    LEFT JOIN  {{ source('helix_analytics_de_proj_cdw','DIM_REFERRAL_AGENCY') }} LookupReferralAgency2 ON ERVISITS_SQ_1.NativeReferralAgencyID = LookupReferralAgency2.Epic_POS_ID
    LEFT JOIN (SELECT ARRIVAL_MODE_ID as ArrivalModeID, ARRIVAL_MODE_DESCRIPTION as ARRIVALMODEDESC, NATIVE_EPIC_ARRIVAL_MODE_ID as NativeEpicArrivalModeID 
	FROM {{ source('helix_analytics_de_proj_cdw','DIM_ARRIVAL_MODE') }} WHERE NATIVE_EPIC_ARRIVAL_MODE_ID IS NOT NULL) LookupErArrivalMode1 
	ON ERVISITS_SQ_1.NativeArrivalModeID = LookupErArrivalMode1.NativeEpicArrivalModeID 

    LEFT JOIN (SELECT REFERRAL_AGENCY_ID_SK as ReferralAgencyID, Epic_POS_ID, REFERRAL_AGENCY_DESCRIPTION as REFERRALAGENCYDESC FROM {{ source('helix_analytics_de_proj_cdw','DIM_REFERRAL_AGENCY') }} WHERE Epic_POS_ID IS NOT NULL) LookupReferralAgency1 
    ON ERVISITS_SQ_1.NativeDischReferralAgencyID = LookupReferralAgency1.Epic_POS_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ENCOUNTER_TYPE') }} LookupErEncounterType1 ON ERVISITS_SQ_1.NativeErEncounterTypeID = LookupErEncounterType1.NATIVE_ENCOUNTER_TYPE_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','FACT_ER_ENCOUNTER') }} ErVisits1 ON ERVISITS_SQ_1.NativeErVisitID = ErVisits1.Native_Er_Visit_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ER_AREA') }} LookupErArea1 ON ERVISITS_SQ_1.NativeErArea = LookupErArea1.NATIVE_ER_AREA_ID
    
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_DISPOSITION') }} XwalkEPICDisposition1 ON ERVISITS_SQ_1.NativeHspEncDispositionID = XwalkEPICDisposition1.DISCH_DISP_C
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT') }} LookupDepartment1 ON ERVISITS_SQ_1.NativeArrivalEventDeptID = LookupDepartment1.NATIVE_DEPARTMENT_ID 
	AND ERVISITS_SQ_1.SourceSystem = LookupDepartment1.DATA_SOURCE_NAME 
)


--SELECT * FROM ERVISITS_EXP1


,EXP_ERVISITS_DEFAULTS AS 
(
    SELECT DISTINCT
    ERVISITS_EXP1_1.lkp_NativeErVisitID AS lkp_NativeErVisitID
    -- IIF(ISNULL(ERPRIORITYDESC), 'BLANK', ltrim(rtrim(ERPRIORITYDESC)))
    
     ,CASE WHEN LookupERPriority1.ER_PRIORITY_DESCRIPTION IS NULL THEN 'BLANK' ELSE LTRIM(RTRIM(LookupERPriority1.ER_PRIORITY_DESCRIPTION)) END AS o_ERPRIORITYDESC
    -- IIF(ISNULL(lkp_ERDISPOSITIONDESC), 'BLANK',ltrim(rtrim(lkp_ERDISPOSITIONDESC)))
    ,CASE WHEN LookupERDisposition1.ER_DISPOSITION_DESCRIPTION IS NULL THEN 'BLANK' ELSE LTRIM(RTRIM(LookupERDisposition1.ER_DISPOSITION_DESCRIPTION)) END AS o_ERDISPOSITIONDESC
    ,ERVISITS_EXP1_1.lkp_ErVisitID AS lkp_ErVisitID
    ,ERVISITS_EXP1_1.NativeErVisitID AS NativeErVisitID
    ,ERVISITS_EXP1_1.NativeAcctNumID AS NativeAcctNumID
    ,ERVISITS_EXP1_1.PatientID AS PatientID
    ,ERVISITS_EXP1_1.MRN AS MRN
    ,ERVISITS_EXP1_1.o_Age AS AGE
    ,ERVISITS_EXP1_1.o_AGEDAYS AS AGEDAYS
    ,ERVISITS_EXP1_1.ArrivalDateTime AS ArrivalDateTime
    ,ERVISITS_EXP1_1.Triaged AS Triaged
    ,ERVISITS_EXP1_1.SeenByMD AS SeenByMD
    ,ERVISITS_EXP1_1.Discharged AS Discharged
    -- IIF(NOT ISNULL(lkp_FacilityID),lkp_FacilityID,0)
    -- ,CASE WHEN ERVISITS_EXP1_1.o_lkp_FacilityMasterID IS NOT NULL THEN ERVISITS_EXP1_1.o_lkp_FacilityMasterID ELSE 0 END AS 
    ,ERVISITS_EXP1_1.ChiefComplaint AS ChiefComplaint
    -- IIF(NOT ISNULL(lkp_PriorityID),lkp_PriorityID,iif(isnull(lkp_PriorityID) and isnull(NativePriorityID), -1,0))
    ,CASE WHEN ERVISITS_EXP1_1.lkp_PriorityID IS NOT NULL THEN ERVISITS_EXP1_1.lkp_PriorityID 
          WHEN ERVISITS_EXP1_1.lkp_PriorityID IS NULL AND  ERVISITS_EXP1_1.NativePriorityID IS NULL THEN -1 
          ELSE 0 END AS PriorityID
    ,ERVISITS_EXP1_1.NativePriorityID AS NativePriorityID
    --iif(not isnull(lkp_ErDispositionID),lkp_ErDispositionID, iif(isnull(lkp_ErDispositionID) and isnull(NativeErDisposition),-1,0))
    ,CASE WHEN ERVISITS_EXP1_1.lkp_ErDispositionID IS NOT NULL THEN ERVISITS_EXP1_1.lkp_ErDispositionID 
        
         WHEN ERVISITS_EXP1_1.lkp_ErDispositionID IS NULL   
         --and ERVISITS_EXP1_1.NativeErDispositionI IS NULL 
          THEN -1 
          ELSE 0 END AS ErDispositionID
    ,ERVISITS_EXP1_1.NativeDispositionID AS NativeDispositionID
    ,DIM_DISPOSITION1.DISPOSITION_ID_SK AS DISPOSITION_KEY
    -- IIF(ISNULL(DISPOSITION_DESC), 'BLANK',ltrim(rtrim(DISPOSITION_DESC)))
    ,CASE WHEN DIM_DISPOSITION1.DISPOSITION_DESCRIPTION IS NULL THEN 'BLANK' ELSE LTRIM(RTRIM(DIM_DISPOSITION1.DISPOSITION_DESCRIPTION )) END AS o_DISPOSITION_DESC 
    -- IIF(not isnull(lkp_ErAreaID),lkp_ErAreaID,IIF(ISNULL(lkp_ErAreaID) AND isnull(NativeErAreaID),-1,0))
    ,CASE WHEN ERVISITS_EXP1_1.lkp_ErAreaID IS NOT NULL THEN ERVISITS_EXP1_1.lkp_ErAreaID 
          WHEN ERVISITS_EXP1_1.lkp_ErAreaID IS NULL AND  ERVISITS_EXP1_1.NativeErAreaID IS NULL THEN -1 
          ELSE 0 END AS ErAreaID
    -- IIF(ISNULL(lkp_ERAreaDesc), 'BLANK', ltrim(rtrim(lkp_ERAreaDesc)))
    ,CASE WHEN ERVISITS_EXP1_1.lkp_ERAreaDesc IS NULL THEN 'BLANK' ELSE LTRIM(RTRIM(ERVISITS_EXP1_1.lkp_ERAreaDesc )) END AS ErAreaDesc
    ,ERVISITS_EXP1_1.NativeErAreaID AS NativeErAreaID
    -- iif(NOT ISNULL(lkp_BillingProviderID),lkp_BillingProviderID,iif(isnull(lkp_BillingProviderID) and isnull(in_NativeBillingProviderID),-1,0))
    ,CASE WHEN ERVISITS_EXP1_1.lkp_ProviderID IS NOT NULL THEN ERVISITS_EXP1_1.lkp_ProviderID 
          WHEN ERVISITS_EXP1_1.lkp_ProviderID IS NULL AND  ERVISITS_EXP1_1.NativeBillingProviderID IS NULL THEN -1 
          ELSE 0 END AS BillingProviderID
    ,ERVISITS_EXP1_1.NativeBillingProviderID AS NativeBillingProviderID
    -- IIF(not isnull(in_NativeInsuranceID),in_NativeInsuranceID,'0')
    
    ,CASE WHEN ERVISITS_EXP1_1.NativeInsuranceID IS NOT NULL THEN ERVISITS_EXP1_1.NativeInsuranceID ELSE 0 END AS NativeInsuranceID
    -- IIF(not isnull(lkp_InsuranceID),lkp_InsuranceID,iif(isnull(lkp_InsuranceID) and isnull(in_NativeInsuranceID),-1,0))
    ,CASE WHEN ERVISITS_EXP1_1.lkp_InsuranceID IS NOT NULL THEN ERVISITS_EXP1_1.lkp_InsuranceID 
          WHEN ERVISITS_EXP1_1.lkp_InsuranceID IS NULL AND ERVISITS_EXP1_1.NativeInsuranceID IS NULL THEN -1
          ELSE 0 END AS InsuranceID
    -- ,IIF(NOT ISNULL(lkp_IpaID),lkp_IpaID,2)
    ,CASE WHEN ERVISITS_EXP1_1.lkp_IpaID IS NOT NULL THEN ERVISITS_EXP1_1.lkp_IpaID ELSE 2 END AS IpaID
    ,CASE WHEN ERVISITS_EXP1_1.lkp_NativeIpaID IS NOT NULL THEN ERVISITS_EXP1_1.lkp_NativeIpaID ELSE '0' END AS NativeIpaID 
    ,ERVISITS_EXP1_1.NativeInsurancePolicyNum as NativeInsurancePolicyNum 
    -- iif(not isnull(lkp_ReferralAgencyID), lkp_ReferralAgencyID, iif(isnull(lkp_ReferralAgencyID) and isnull(NativeReferralAgencyID),-1,0))
    ,CASE WHEN ERVISITS_EXP1_1.lkp_ReferralAgencyID IS NOT NULL THEN ERVISITS_EXP1_1.lkp_ReferralAgencyID 
          WHEN ERVISITS_EXP1_1.lkp_ReferralAgencyID IS NULL AND  ERVISITS_EXP1_1.NativeReferralAgencyID IS NULL THEN -1 
          ELSE 0 END AS ReferralAgencyID
    ,ERVISITS_EXP1_1.NativeReferralAgencyID AS NativeReferralAgencyID
    ,ERVISITS_EXP1_1.NativeErEncounterTypeID AS NativeErEncounterTypeID
    -- iif(not isnull(lkp_EncounterTypeId), lkp_EncounterTypeId, iif(isnull(lkp_EncounterTypeId) and isnull(NativeErEncounterTypeID), -1,0))
    ,CASE WHEN ERVISITS_EXP1_1.lkp_ErEncounterTypeID IS NOT NULL THEN ERVISITS_EXP1_1.lkp_ErEncounterTypeID 
          WHEN ERVISITS_EXP1_1.lkp_ErEncounterTypeID IS NULL AND  ERVISITS_EXP1_1.NativeErEncounterTypeID IS NULL THEN -1 
          ELSE 0 END AS ErEncounterTypeID
    -- IIF(ISNULL(lkp_ErEncounterTypeDesc), 'BLANK', ltrim(rtrim(lkp_ErEncounterTypeDesc)))
   
    ,CASE WHEN ERVISITS_EXP1_1.lkp_ErEncounterTypeDesc IS NULL  THEN 'BLANK' ELSE ltrim(rtrim(ERVISITS_EXP1_1.lkp_ErEncounterTypeDesc)) END AS o_ErEncounterTypeDesc

    ,CASE WHEN LookupReferralAgency1.REFERRAL_AGENCY_DESCRIPTION IS NULL THEN 'BLANK' ELSE ltrim(rtrim(LookupReferralAgency1.REFERRAL_AGENCY_DESCRIPTION)) END AS o_REFERRALAGENCYDESC
    ,CASE WHEN LOOKUPIPA1.IPA_DESCRIPTION IS NULL THEN 'BLANK' ELSE ltrim(rtrim(LOOKUPIPA1.IPA_DESCRIPTION)) END AS o_IPADESC
    -- IIF(ISNULL(lkp_ARRIVALMODEDESC), 'BLANK', ltrim(rtrim(lkp_ARRIVALMODEDESC)))
    ,CASE WHEN ERVISITS_EXP1_1.lkp_ARRIVALMODEDESC IS NULL THEN 'BLANK' ELSE ltrim(rtrim(ERVISITS_EXP1_1.lkp_ARRIVALMODEDESC)) END AS o_ARRIVALMODEDESC
    -- iif(not isnull(lkp_DischReferralAgencyID),lkp_DischReferralAgencyID,iif(isnull(lkp_DischReferralAgencyID) and isnull(NativeDischReferralAgencyID),-1,0))
    ,CASE WHEN ERVISITS_EXP1_1.lkp_DischReferralAgencyID IS NOT NULL THEN ERVISITS_EXP1_1.lkp_DischReferralAgencyID 
          WHEN ERVISITS_EXP1_1.lkp_DischReferralAgencyID IS NULL AND  ERVISITS_EXP1_1.NativeDischReferralAgencyID IS NULL THEN -1 
          ELSE 0 END AS DischReferralAgencyID
    -- iif(not isnull(lkp_ArrivalModeID), lkp_ArrivalModeID, iif(isnull(lkp_ArrivalModeID) and isnull(NativeArrivalModeID),-1,0))
    ,CASE WHEN ERVISITS_EXP1_1.lkp_ArrivalModeID IS NOT NULL THEN ERVISITS_EXP1_1.lkp_ArrivalModeID 
          WHEN ERVISITS_EXP1_1.lkp_ArrivalModeID IS NULL AND  ERVISITS_EXP1_1.NativeArrivalModeID IS NULL THEN -1 
          ELSE 0 END AS ArrivalModeID
    ,ERVISITS_EXP1_1.NativeArrivalModeID AS NativeArrivalModeID
    ,ERVISITS_EXP1_1.NativeDischReferralAgencyID AS NativeDischReferralAgencyID 
    -- IIF(ISNULL(DISCH_REFERRAL_AGENCY_DESC), 'BLANK', ltrim(rtrim(DISCH_REFERRAL_AGENCY_DESC)))
    ,CASE WHEN LOOKUPREFERRALAGENCY2.REFERRAL_AGENCY_DESCRIPTION  IS NULL THEN 'BLANK' ELSE ltrim(rtrim(LOOKUPREFERRALAGENCY2.REFERRAL_AGENCY_DESCRIPTION )) END AS o_DISCH_REFERRAL_AGENCY_DESC
    ,ERVISITS_EXP1_1.NativeMRN AS NativeMRN
    ,ERVISITS_EXP1_1.NativePatientID AS NativePatientID
    ,ERVISITS_EXP1_1.SourceDate AS SourceDate
    ,ERVISITS_EXP1_1.WaitMinutes AS WaitMinutes
    ,ERVISITS_EXP1_1.RegistrationDateTime AS RegistrationDateTime
    ,ERVISITS_EXP1_1.NativeHspEncDispositionID AS NativeHspEncDispositionID
    ,ERVISITS_EXP1_1.lkp_HspEncDispositionID AS lkp_HspEncDispositionID
    -- iif(not isnull(lkp_HspEncDispositionID),lkp_HspEncDispositionID,iif(isnull(lkp_HspEncDispositionID) and isnull(NativeHspEncDispositionID),-1,0))
    ,CASE WHEN ERVISITS_EXP1_1.lkp_HspEncDispositionID IS NOT NULL THEN ERVISITS_EXP1_1.lkp_HspEncDispositionID 
          WHEN ERVISITS_EXP1_1.lkp_HspEncDispositionID IS NULL AND  ERVISITS_EXP1_1.NativeHspEncDispositionID IS NULL THEN -1 
          ELSE 0 END AS Correct_lkp_HspEncDispositionID
    ,ERVISITS_EXP1_1.NativeEpisodeID as NativeEpisodeID
    ,ERVISITS_EXP1_1.ErAdmissionDT as ErAdmissionDT
    ,ERVISITS_EXP1_1.ArrivalEventDT as ArrivalEventDT
    ,ERVISITS_EXP1_1.o_NativeArrivalEventDeptID AS o_NativeArrivalEventDeptID
    ,ERVISITS_EXP1_1.ArrivalEventDeptID AS ArrivalEventDeptID
    -- iif(not isnull(ArrivalEventDeptID),ArrivalEventDeptID, iif(isnull(ArrivalEventDeptID) and isnull(o_NativeArrivalEventDeptID), -1,0))
    ,CASE WHEN ERVISITS_EXP1_1.ArrivalEventDeptID IS NOT NULL THEN ERVISITS_EXP1_1.ArrivalEventDeptID 
          WHEN ERVISITS_EXP1_1.ArrivalEventDeptID IS NULL AND  ERVISITS_EXP1_1.o_NativeArrivalEventDeptID IS NULL THEN -1 
          ELSE 0 END AS Correct_ArrivalEventDeptID
    ,ERVISITS_EXP1_1.NativeArrivalFacilityID AS NativeArrivalFacilityID
    ,ERVISITS_EXP1_1.ArrivalEventFacilityID AS ArrivalEventFacilityID
    -- iif(NativeArrivalFacilityID = '10202', 1, iif(not isnull(ArrivalEventFacilityID),ArrivalEventFacilityID,iif(isnull(ArrivalEventFacilityID) and isnull(NativeArrivalFacilityID),-1,0)))
    ,CASE WHEN ERVISITS_EXP1_1.NativeArrivalFacilityID = '10202' THEN 1
          WHEN ERVISITS_EXP1_1.ArrivalEventFacilityID IS NOT NULL THEN ERVISITS_EXP1_1.ArrivalEventFacilityID
          WHEN ERVISITS_EXP1_1.ArrivalEventFacilityID IS NULL AND ERVISITS_EXP1_1.NativeArrivalFacilityID IS NULL THEN -1
          ELSE 0 END AS o_ArrivalEventFacilityID
  
    ,ERVISITS_EXP1_1.ADT_ARRIVAL_TIME AS ADT_ARRIVAL_TIME
   
    ,CASE WHEN (
            CASE WHEN TO_CHAR(ERVISITS_EXP1_1.NativeFacilityID) IS NULL THEN TO_CHAR(ERVISITS_EXP1_1.NativeArrivalFacilityID) ELSE TO_CHAR(ERVISITS_EXP1_1.NativeFacilityID) END ) = '10202' 
     		THEN 1   
     		WHEN TO_CHAR(ERVISITS_EXP1_1.NativeFacilityID) IS NOT NULL THEN ERVISITS_EXP1_1.o_lkp_FacilityMasterID
    END AS o_FacilityID
    -- IIF(not isnull(NativeChargeLocationID),lkp_ChargeLocationID,iif(isnull(ArrivalEventDeptID), 0, ArrivalEventDeptID ))
    ,CASE WHEN ERVISITS_EXP1_1.NativeChargeLocationID IS NOT NULL THEN ERVISITS_EXP1_1.lkp_DeptId
          WHEN ERVISITS_EXP1_1.ArrivalEventDeptID IS NULL THEN 0
          ELSE ERVISITS_EXP1_1.ArrivalEventDeptID END AS o_ChargeLocationID
	,ERVISITS_EXP1_1.NativeChargeLocationID AS o_NativeFacilityID
    -- iif(isnull(NativeFacilityID), NativeArrivalFacilityID, NativeFacilityID)
    -- iif(isnull(NativeChargeLocationID), o_NativeArrivalEventDeptID, NativeChargeLocationID)
    ,CASE WHEN ERVISITS_EXP1_1.NativeChargeLocationID IS NULL THEN ERVISITS_EXP1_1.NativeChargeLocationID ELSE ERVISITS_EXP1_1.NativeChargeLocationID 
    END AS o_NativeChargeLocationID
    -- iif(isnull(in_NativeBillingProviderID), 'BLANK', in_NativeBillingProviderID)
	,ERVISITS_EXP1_1.LAST_MODIFIED_DATE

    FROM ERVISITS_EXP1 ERVISITS_EXP1_1
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ER_PRIORITY') }} LookupERPriority1 ON ERVISITS_EXP1_1.lkp_PriorityID = LookupERPriority1.ER_PRIORITY_ID_SK
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ER_DISPOSITION') }} LookupERDisposition1 ON ERVISITS_EXP1_1.lkp_ERDISPOSITIONID = LookupERDisposition1.ER_DISPOSITION_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DISPOSITION')}} DIM_DISPOSITION1 ON ERVISITS_EXP1_1.NativeHspEncDispositionID = DIM_DISPOSITION1.NATIVE_DISPOSITION_ID 
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_cdw','DIM_REFERRAL_AGENCY') }} WHERE EPIC_POS_ID IS NOT NULL) LookupReferralAgency1 ON ERVISITS_EXP1_1.NativeReferralAgencyID = LookupReferralAgency1.EPIC_POS_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_IPA') }} LOOKUPIPA1 ON ERVISITS_EXP1_1.o_IpaID = LOOKUPIPA1.IPA_ID
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_REFERRAL_AGENCY') }} LOOKUPREFERRALAGENCY2 ON ERVISITS_EXP1_1.o_DischReferralAgencyID = LOOKUPREFERRALAGENCY2.REFERRAL_AGENCY_ID_SK
)

,EXP_ERVISITS_ISHOLD AS 
(
    SELECT 
     EXP_ERVISITS_DEFAULTS1.lkp_NativeErVisitID AS lkp_NativeErVisitID
    ,EXP_ERVISITS_DEFAULTS1.NativeErVisitID AS NativeErVisitID
    ,EXP_ERVISITS_DEFAULTS1.o_ERPRIORITYDESC AS o_ERPRIORITYDESC
    ,EXP_ERVISITS_DEFAULTS1.o_ERDISPOSITIONDESC AS o_ERDISPOSITIONDESC
    ,EXP_ERVISITS_DEFAULTS1.PatientID AS PatientID
    ,EXP_ERVISITS_DEFAULTS1.MRN AS MRN
    ,EXP_ERVISITS_DEFAULTS1.Age AS AGE
    ,EXP_ERVISITS_DEFAULTS1.AGEDAYS AS AGEDAYS
    ,EXP_ERVISITS_DEFAULTS1.ArrivalEventDT AS ArrivalEventDT
    ,EXP_ERVISITS_DEFAULTS1.Triaged AS Triaged
    ,EXP_ERVISITS_DEFAULTS1.SeenByMD AS SeenByMD
    ,EXP_ERVISITS_DEFAULTS1.Discharged AS Discharged
    ,EXP_ERVISITS_DEFAULTS1.o_FacilityID AS FacilityID
    ,EXP_ERVISITS_DEFAULTS1.o_NativeFacilityID AS NativeFacilityID
    ,EXP_ERVISITS_DEFAULTS1.NATIVEINSURANCEPOLICYNUM AS NATIVEINSURANCEPOLICYNUM
    --,EXP_ERVISITS_DEFAULTS1
    ,EXP_ERVISITS_DEFAULTS1.ChiefComplaint AS ChiefComplaint
    ,EXP_ERVISITS_DEFAULTS1.PriorityID AS PriorityID
    ,EXP_ERVISITS_DEFAULTS1.o_IPADESC as o_IPADESC
    ,EXP_ERVISITS_DEFAULTS1.o_REFERRALAGENCYDESC as o_REFERRALAGENCYDESC
    ,EXP_ERVISITS_DEFAULTS1.NativePriorityID AS NativePriorityID
    ,EXP_ERVISITS_DEFAULTS1.ErDispositionID AS ErDispositionID
    ,EXP_ERVISITS_DEFAULTS1.NativeDispositionID AS NativeDispositionID
    ,EXP_ERVISITS_DEFAULTS1.DISPOSITION_KEY AS DISPOSITION_KEY
    ,EXP_ERVISITS_DEFAULTS1.o_DISPOSITION_DESC AS o_DISPOSITION_DESC
    ,EXP_ERVISITS_DEFAULTS1.o_ChargeLocationID AS ChargeLocationID
    ,EXP_ERVISITS_DEFAULTS1.o_NativeChargeLocationID AS NativeChargeLocationID
    ,EXP_ERVISITS_DEFAULTS1.ErAreaID AS ErAreaID
    ,EXP_ERVISITS_DEFAULTS1.o_DISCH_REFERRAL_AGENCY_DESC AS o_DISCH_REFERRAL_AGENCY_DESC
    ,EXP_ERVISITS_DEFAULTS1.ErAreaDesc AS ErAreaDesc
    ,EXP_ERVISITS_DEFAULTS1.NativeErAreaID AS NativeErAreaID
    ,EXP_ERVISITS_DEFAULTS1.BillingProviderID AS BillingProviderID
    
    ,EXP_ERVISITS_DEFAULTS1.NativeBillingProviderID AS NativeBillingProviderID  
    ,EXP_ERVISITS_DEFAULTS1.o_ARRIVALMODEDESC AS o_ARRIVALMODEDESC  
    ,EXP_ERVISITS_DEFAULTS1.InsuranceID AS InsuranceID
    ,EXP_ERVISITS_DEFAULTS1.NativeInsuranceID AS NativeInsuranceID
    ,EXP_ERVISITS_DEFAULTS1.ReferralAgencyID AS ReferralAgencyID
    ,EXP_ERVISITS_DEFAULTS1.NativeReferralAgencyID AS NativeReferralAgencyID
    ,'SESSSTARTTIME' AS UpdateDateTime
    ,'INFORMATICA' AS EtlProcess
    ,EXP_ERVISITS_DEFAULTS1.IpaID as IpaID
    ,EXP_ERVISITS_DEFAULTS1.NativeIpaID AS NativeIpaID
    ,EXP_ERVISITS_DEFAULTS1.NativeErEncounterTypeID AS NativeErEncounterTypeID
    ,EXP_ERVISITS_DEFAULTS1.ErEncounterTypeID AS ErEncounterTypeID
    ,EXP_ERVISITS_DEFAULTS1.o_ErEncounterTypeDesc AS o_ErEncounterTypeDesc
    ,EXP_ERVISITS_DEFAULTS1.ArrivalModeID AS ArrivalModeID
    ,EXP_ERVISITS_DEFAULTS1.NativeArrivalModeID AS NativeArrivalModeID
	,EXP_ERVISITS_DEFAULTS1.NATIVEACCTNUMID AS NATIVEACCTNUMID
    ,EXP_ERVISITS_DEFAULTS1.DischReferralAgencyID AS DischReferralAgencyID
    ,NativeDischReferralAgencyID AS NativeDischReferralAgencyID
   
   -- isnull(PatientID) or isnull(MRN) or isnull(ArrivalDateTime) or isnull(NativeFacilityID) or isnull(NativeChargeLocationID) or isnull(NativeBillingProviderID) or isnull(ErEncounterTypeID) or isnull(NativeAcctNumID) or isnull(NativeMRN) or isnull(Sourcedate)
    
    ,EXP_ERVISITS_DEFAULTS1.NativeMRN AS NativeMRN
    ,EXP_ERVISITS_DEFAULTS1.NativePatientID AS NativePatientID
    ,EXP_ERVISITS_DEFAULTS1.SourceDate AS SourceDate
    ,EXP_ERVISITS_DEFAULTS1.WaitMinutes AS WaitMinutes
    ,EXP_ERVISITS_DEFAULTS1.lkp_ErVisitID AS lkp_ErVisitID
    ,EXP_ERVISITS_DEFAULTS1.RegistrationDateTime AS RegistrationDateTime
    ,EXP_ERVISITS_DEFAULTS1.NativeHspEncDispositionID AS NativeHspEncDispositionID
    ,EXP_ERVISITS_DEFAULTS1.Correct_lkp_HspEncDispositionID AS lkp_HspEncDispositionID
    ,EXP_ERVISITS_DEFAULTS1.NativeEpisodeID as NativeEpisodeID
    ,EXP_ERVISITS_DEFAULTS1.ErAdmissionDT as ErAdmissionDT
    ,EXP_ERVISITS_DEFAULTS1.o_NativeArrivalEventDeptID AS o_NativeArrivalEventDeptID
    ,EXP_ERVISITS_DEFAULTS1.Correct_ArrivalEventDeptID AS ArrivalEventDeptID
    ,EXP_ERVISITS_DEFAULTS1.NativeArrivalFacilityID AS NativeArrivalFacilityID
    ,EXP_ERVISITS_DEFAULTS1.o_ArrivalEventFacilityID AS ArrivalEventFacilityID
    ,EXP_ERVISITS_DEFAULTS1.ADT_ARRIVAL_TIME AS ADT_ARRIVAL_TIME
    ,-1 AS ADTSTATUSID
    ,-1 AS ADTCONFSTATUSID
    ,EXP_ERVISITS_DEFAULTS1.ArrivalDateTime AS ArrivalDateTime
    ,TO_NUMBER(TO_CHAR(EXP_ERVISITS_DEFAULTS1.ArrivalDateTime,'YYYYMMDD')) AS ARRIVAL_DATEKEY
    ,TO_NUMBER(TO_CHAR(EXP_ERVISITS_DEFAULTS1.Triaged,'YYYYMMDD')) AS TRIAGED_DATEKEY
    ,TO_NUMBER(TO_CHAR(EXP_ERVISITS_DEFAULTS1.SeenByMD,'YYYYMMDD')) AS SEENBYMD_DATEKEY
    ,TO_NUMBER(TO_CHAR(EXP_ERVISITS_DEFAULTS1.Discharged,'YYYYMMDD')) AS DISCHARGED_DATEKEY
    ,TO_NUMBER(TO_CHAR(EXP_ERVISITS_DEFAULTS1.ArrivalDateTime,'YYYYMMDD')) AS ARRIVALEVENT_DATEKEY
    ,TO_NUMBER(TO_CHAR(EXP_ERVISITS_DEFAULTS1.ArrivalEventDT,'YYYYMMDD')) AS ADTARRIVAL_DATEKEY
    ,TO_NUMBER(TO_CHAR(EXP_ERVISITS_DEFAULTS1.ErAdmissionDT,'YYYYMMDD')) AS ERADMISSION_DATEKEY
	,EXP_ERVISITS_DEFAULTS1.LAST_MODIFIED_DATE


    FROM EXP_ERVISITS_DEFAULTS EXP_ERVISITS_DEFAULTS1
)

--SELECT * FROM EXP_ERVISITS_ISHOLD

,FINAL_ERVISITS AS 
(
    SELECT DISTINCT 
    EXP_ERVISITS_ISHOLD1.lkp_NativeErVisitID AS lkp_NATIVEERVISITID
    ,EXP_ERVISITS_ISHOLD1.NativeErVisitID AS NATIVEERVISITID
	,(TO_NUMBER(EXP_ERVISITS_ISHOLD1.NATIVEERVISITID) + 100000000000) as ER_VISIT_ID_SK
    ,NULL AS ACCTNUMID
    ,EXP_ERVISITS_ISHOLD1.NATIVEACCTNUMID AS NATIVEACCTNUMID
    ,EXP_ERVISITS_ISHOLD1.PATIENTID AS PATIENTID
    ,EXP_ERVISITS_ISHOLD1.MRN AS MRN
    ,EXP_ERVISITS_ISHOLD1.TRIAGED AS TRIAGED
    ,EXP_ERVISITS_ISHOLD1.SEENBYMD AS SEENBYMD
    ,EXP_ERVISITS_ISHOLD1.DISCHARGED AS DISCHARGED
    ,EXP_ERVISITS_ISHOLD1.ErDispositionID AS ERDISPOSITIONID
    ,EXP_ERVISITS_ISHOLD1.NativeDispositionID AS NATIVEDISPOSITIONID
    ,NULL AS BPSYCH
    ,EXP_ERVISITS_ISHOLD1.PriorityID AS PRIORITYID
    ,EXP_ERVISITS_ISHOLD1.NativePriorityID AS NATIVEPRIORITYID
    ,EXP_ERVISITS_ISHOLD1.FacilityID AS FACILITYID
    ,EXP_ERVISITS_ISHOLD1.NativeFacilityID AS NATIVEFACILITYID
    ,EXP_ERVISITS_ISHOLD1.AGE AS AGE
    ,EXP_ERVISITS_ISHOLD1.AGEDAYS AS AGEDAYS 
    ,EXP_ERVISITS_ISHOLD1.InsuranceID AS INSURANCEID
    ,EXP_ERVISITS_ISHOLD1.NativeInsuranceID AS NATIVEINSURANCEID
    ,EXP_ERVISITS_ISHOLD1.IPAID AS IPAID
    ,EXP_ERVISITS_ISHOLD1.NativeIpaID AS NATIVEIPAID
    ,EXP_ERVISITS_ISHOLD1.ErEncounterTypeID AS ERENCOUNTERTYPEID
    ,EXP_ERVISITS_ISHOLD1.ChargeLocationID AS CHARGELOCATIONID
    ,EXP_ERVISITS_ISHOLD1.NativeChargeLocationID AS NATIVECHARGELOCATIONID
    ,EXP_ERVISITS_ISHOLD1.BillingProviderID AS BILLINGPROVIDERID
    ,EXP_ERVISITS_ISHOLD1.NativeBillingProviderID AS NATIVEBILLINGPROVIDERID
    ,EXP_ERVISITS_ISHOLD1.Sourcedate AS SOURCEDATE
    ,EXP_ERVISITS_ISHOLD1.NativeErEncounterTypeID AS NATIVEERENCOUNTERTYPEID
    ,EXP_ERVISITS_ISHOLD1.ReferralAgencyID AS REFERRALAGENCYID
    ,EXP_ERVISITS_ISHOLD1.NativeReferralAgencyID AS NATIVEREFERRALAGENCYID
    ,EXP_ERVISITS_ISHOLD1.ArrivalModeID AS ARRIVALMODEID
    ,EXP_ERVISITS_ISHOLD1.NativeArrivalModeID AS NATIVEARRIVALMODEID
    ,EXP_ERVISITS_ISHOLD1.DischReferralAgencyID AS DISCHREFERRALAGENCYID
    ,EXP_ERVISITS_ISHOLD1.NativeDischReferralAgencyID AS NATIVEDISCHREFERRALAGENCYID
--     , AS CREATEJOBID
--     , AS UPDATEJOBID
    ,NULL AS ICD9DXDISPLAY
    ,EXP_ERVISITS_ISHOLD1.RegistrationDateTime AS REGISTRATIONDATETIME
    ,EXP_ERVISITS_ISHOLD1.NativeInsurancePolicyNum AS NATIVEINSURANCEPOLICYNUM
    ,EXP_ERVISITS_ISHOLD1.WaitMinutes AS WAITMINUTES
    ,EXP_ERVISITS_ISHOLD1.ArrivalEventDT AS ARRIVALEVENTDT
    ,EXP_ERVISITS_ISHOLD1.ArrivalDateTime AS ARRIVALDATETIME
    ,NULL AS EVALSTARTDATETIME
    ,NULL AS EVALENDDATETIME
    ,EXP_ERVISITS_ISHOLD1.ErAreaID AS ERAREAID
    ,EXP_ERVISITS_ISHOLD1.NativeErAreaID AS NATIVEERAREAID
    ,EXP_ERVISITS_ISHOLD1.ChiefComplaint AS CHIEFCOMPLAINT
    ,NULL AS CHIEFCOMPLAINTPTR

--     , AS UPDATEKEY
    ,EXP_ERVISITS_ISHOLD1.NativeMRN AS NATIVEMRN
    ,EXP_ERVISITS_ISHOLD1.NativePatientID AS NATIVEPATIENTID
    ,NULL AS ADTSTATUSID
    ,NULL AS ADTSTATUSABBR
    ,NULL AS ADTCONFSTATUSID
    ,NULL AS ADTCONFSTATUSABBR
    ,EXP_ERVISITS_ISHOLD1.lkp_HspEncDispositionID AS HSPENCDISPOSITIONID
    ,EXP_ERVISITS_ISHOLD1.NativeHspEncDispositionID AS NATIVEHSPENCDISPOSITIONID
    ,0 AS CURRENTLYINED
    ,NULL AS OPERATION_TYPE
    ,EXP_ERVISITS_ISHOLD1.UpdateDateTime AS OPERATION_TIMESTAMP
    ,EXP_ERVISITS_ISHOLD1.ADT_ARRIVAL_TIME AS ADTARRIVALDT
    ,EXP_ERVISITS_ISHOLD1.ErAdmissionDT AS ERADMISSIONDT
    ,EXP_ERVISITS_ISHOLD1.NativeEpisodeID AS NATIVEEPISODEID
    ,EXP_ERVISITS_ISHOLD1.ArrivalEventDeptID AS ARRIVALEVENTDEPTID
    ,EXP_ERVISITS_ISHOLD1.o_NativeArrivalEventDeptID AS NATIVEARRIVALEVENTDEPTID
    ,EXP_ERVISITS_ISHOLD1.NativeArrivalFacilityID AS NATIVEARRIVALFACILITYID
    ,EXP_ERVISITS_ISHOLD1.ArrivalEventFacilityID AS ARRIVALEVENTFACILITYID
    ,EXP_ERVISITS_ISHOLD1.ARRIVAL_DATEKEY AS ARRIVAL_DATEKEY
    ,EXP_ERVISITS_ISHOLD1.TRIAGED_DATEKEY AS TRIAGED_DATEKEY
    ,EXP_ERVISITS_ISHOLD1.SEENBYMD_DATEKEY AS SEENBYMD_DATEKEY
    ,EXP_ERVISITS_ISHOLD1.DISCHARGED_DATEKEY AS DISCHARGED_DATEKEY
    ,EXP_ERVISITS_ISHOLD1.ARRIVALEVENT_DATEKEY AS ARRIVALEVENT_DATEKEY
    ,NULL AS EVALSTART_DATEKEY
    ,NULL AS EVALEND_DATEKEY
    ,EXP_ERVISITS_ISHOLD1.ADTARRIVAL_DATEKEY AS ADTARRIVAL_DATEKEY
    ,EXP_ERVISITS_ISHOLD1.ERADMISSION_DATEKEY AS ERADMISSION_DATEKEY
    ,EXP_ERVISITS_ISHOLD1.DISPOSITION_KEY AS DEPARTMENT_KEY
    ,DIM_DEPARTMENT1.DEPARTMENT_ID_SK AS ARRIVAL_EVENT_DEPARTMENT_KEY
    ,EXP_ERVISITS_ISHOLD1.o_ErEncounterTypeDesc AS ER_ENCOUNTER_TYPE_DESC
    ,EXP_ERVISITS_ISHOLD1.ERAreaDesc AS ER_AREA_DESC
    ,EXP_ERVISITS_ISHOLD1.DISPOSITION_KEY AS DISPOSITION_KEY
    ,EXP_ERVISITS_ISHOLD1.o_DISPOSITION_DESC AS HSP_ENC_DISPOSTION_DESC
    ,EXP_ERVISITS_ISHOLD1.o_REFERRALAGENCYDESC AS REFERRAL_AGENCY_DESC
    ,EXP_ERVISITS_ISHOLD1.o_DISCH_REFERRAL_AGENCY_DESC AS DISCH_REFERRAL_AGENCY_DESC
    ,EXP_ERVISITS_ISHOLD1.o_IPADESC AS IPA_DESC
    ,EXP_ERVISITS_ISHOLD1.o_ERDISPOSITIONDESC AS ER_DISPOSITION_DESC
    ,EXP_ERVISITS_ISHOLD1.o_ERPRIORITYDESC AS PRIORITY_DESC
    ,EXP_ERVISITS_ISHOLD1.o_ARRIVALMODEDESC AS ARRIVAL_MODE_DESC
	,MD5(RTRIM(EXP_ERVISITS_ISHOLD1.NativeErVisitID || '~' || EXP_ERVISITS_ISHOLD1.PatientID || '~' || EXP_ERVISITS_ISHOLD1.MRN || '~' || EXP_ERVISITS_ISHOLD1.Age || '~' || EXP_ERVISITS_ISHOLD1.AGEDAYS || '~' || EXP_ERVISITS_ISHOLD1.ArrivalDateTime|| '~' || EXP_ERVISITS_ISHOLD1.Triaged || '~' || EXP_ERVISITS_ISHOLD1.SeenByMD || '~' || EXP_ERVISITS_ISHOLD1.Discharged || '~' || EXP_ERVISITS_ISHOLD1.FacilityID || '~' || EXP_ERVISITS_ISHOLD1.NativeFacilityID || '~' || EXP_ERVISITS_ISHOLD1.ChiefComplaint || '~' || EXP_ERVISITS_ISHOLD1.PriorityID || '~' || EXP_ERVISITS_ISHOLD1.NativePriorityID || '~' || EXP_ERVISITS_ISHOLD1.ErDispositionID || '~' || EXP_ERVISITS_ISHOLD1.NativeDispositionID|| '~' || EXP_ERVISITS_ISHOLD1.ChargeLocationID || '~' || EXP_ERVISITS_ISHOLD1.NativeChargeLocationID || '~' || EXP_ERVISITS_ISHOLD1.ErAreaID || '~' || EXP_ERVISITS_ISHOLD1.NativeErAreaID || '~' || EXP_ERVISITS_ISHOLD1.BillingProviderID || '~' || EXP_ERVISITS_ISHOLD1.NativeBillingProviderID || '~' || EXP_ERVISITS_ISHOLD1.InsuranceID || '~' || EXP_ERVISITS_ISHOLD1.NativeInsuranceID || '~' || EXP_ERVISITS_ISHOLD1.NATIVEINSURANCEPOLICYNUM || '~' || EXP_ERVISITS_ISHOLD1.ReferralAgencyID|| '~' || EXP_ERVISITS_ISHOLD1.NativeReferralAgencyID || '~' || EXP_ERVISITS_ISHOLD1.NativeHspEncDispositionID || '~' || EXP_ERVISITS_ISHOLD1.NativeEpisodeID || '~' || EXP_ERVISITS_ISHOLD1.ErAdmissionDT || '~' || EXP_ERVISITS_ISHOLD1.ArrivalEventDT || '~' || EXP_ERVISITS_ISHOLD1.o_NativeArrivalEventDeptID || '~' || EXP_ERVISITS_ISHOLD1.ArrivalEventFacilityID || '~' || EXP_ERVISITS_ISHOLD1.NativeArrivalModeID || '~' || DIM_DEPARTMENT1.DEPARTMENT_ID_SK || '~' || EXP_ERVISITS_ISHOLD1.o_ErEncounterTypeDesc || '~' || EXP_ERVISITS_ISHOLD1.ERAreaDesc || '~' || EXP_ERVISITS_ISHOLD1.DISPOSITION_KEY || '~' || EXP_ERVISITS_ISHOLD1.o_DISPOSITION_DESC|| '~' || EXP_ERVISITS_ISHOLD1.o_REFERRALAGENCYDESC|| '~' || EXP_ERVISITS_ISHOLD1.o_IPADESC|| '~' || EXP_ERVISITS_ISHOLD1.o_DISCH_REFERRAL_AGENCY_DESC|| '~' || EXP_ERVISITS_ISHOLD1.o_ERDISPOSITIONDESC|| '~' || EXP_ERVISITS_ISHOLD1.o_ERPRIORITYDESC|| '~' || EXP_ERVISITS_ISHOLD1.o_ARRIVALMODEDESC,'~')) AS UPDATEKEY
	,COALESCE(EXP_ERVISITS_ISHOLD1.LAST_MODIFIED_DATE, CURRENT_TIMESTAMP) AS LAST_MODIFIED_DATE
	FROM 
    EXP_ERVISITS_ISHOLD EXP_ERVISITS_ISHOLD1
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_cdw','DIM_DEPARTMENT') }} 
    --WHERE IS_DEPARTMENT_YN = 'Y'
    )DIM_DEPARTMENT1 ON TO_CHAR(EXP_ERVISITS_ISHOLD1.o_NativeArrivalEventDeptID) = DIM_DEPARTMENT1.NATIVE_DEPARTMENT_ID 
)

SELECT   ADTSTATUSID as ADT_STATUS_ID ,
    NATIVEPATIENTID as NATIVE_PATIENT_ID ,
    NATIVEMRN as NATIVE_MRN ,
    UPDATEKEY as UPDATE_KEY ,
    CHIEFCOMPLAINTPTR as CHIEF_COMPLAINT_PTR ,
    CHIEFCOMPLAINT as CHIEF_COMPLAINT ,
    --TRIAGED as TRIAGED ,
    NATIVEERAREAID as NATIVE_ER_AREA_ID ,
    ErAreaID as ER_AREA_ID ,
    EVALENDDATETIME as EVAL_END_DATETIME ,
    EVALSTARTDATETIME as EVAL_START_DATETIME ,
    ARRIVALDATETIME as ARRIVAL_DATETIME ,
    WAITMINUTES as WAIT_MINUTES ,
    NATIVEINSURANCEPOLICYNUM as NATIVE_INSURANCE_POLICY_NUMERATOR ,
    REGISTRATIONDATETIME as REGISTRATION_DATETIME ,
    ICD9DXDISPLAY as ICD9DX_DISPLAY ,
    NATIVEDISCHREFERRALAGENCYID as  NATIVE_DISCHARGE_REFERRAL_AGENCY_ID ,
    DISCHREFERRALAGENCYID as DISCHARGE_REFERRAL_AGENCY_ID ,
    NATIVEARRIVALMODEID as NATIVE_ARRIVAL_MODE_ID ,
    ArrivalModeID as ARRIVAL_MODE_ID ,
    NATIVEREFERRALAGENCYID as NATIVE_REFERRAL_AGENCY_ID ,
    REFERRALAGENCYID as REFERRAL_AGENCY_ID ,
    NativeErEncounterTypeID as NATIVE_ER_ENCOUNTER_TYPE_ID ,
    SourceDate as SOURCE_DATE ,
    NATIVEBILLINGPROVIDERID as NATIVE_BILLING_PROVIDER_ID ,
    BILLINGPROVIDERID as BILLING_PROVIDER_ID ,
    NATIVECHARGELOCATIONID as NATIVE_CHARGE_LOCATION_ID ,
    CHARGELOCATIONID as CHARGE_LOCATION_ID ,
    ERENCOUNTERTYPEID as ER_ENCOUNTER_TYPE_ID ,
    NativeIpaID as NATIVE_IPA_ID ,
    IPAID as IPA_ID ,
    NATIVEINSURANCEID as NATIVE_INSURANCE_ID ,
    InsuranceID as INSURANCE_ID ,
    AGEDAYS as AGE_DAYS ,
    AGE ,
    NATIVEFACILITYID as NATIVE_FACILITY_ID ,
    FACILITYID as FACILITY_ID ,
    NATIVEPRIORITYID as NATIVE_PRIORITY_ID ,
    PRIORITYID as PRIORITY_ID ,
    BPSYCH as B_PSYCH ,
    NATIVEDISPOSITIONID as NATIVE_DISPOSITION_ID ,
    ERDISPOSITIONID as ER_DISPOSITION_ID ,
    DISCHARGED ,
    SEENBYMD as SEEN_BY_MD ,
    TRIAGED ,
    NULL AS TRIAGED_2,
    NULL AS ENCOUNTER_ID,
    NULL AS OPERATION_TIMESTAMP,
    NULL AS OPERATION_TYPE,
    PATIENTID as PATIENT_ID ,
    NATIVEACCTNUMID as NATIVE_ACCOUNT_NUMBER_ID ,
    ACCTNUMID as ACCOUNT_ID ,
    NATIVEERVISITID as NATIVE_ER_VISIT_ID ,
    ER_VISIT_ID_SK ,
    ARRIVAL_MODE_DESC as ARRIVAL_MODE_DESCRIPTION ,
    PRIORITY_DESC as PRIORITY_DESCRIPTION ,
    ER_DISPOSITION_DESC as ER_DISPOSITION_DESCRIPTION ,
    IPA_DESC as IPA_DESCRIPTION ,
    DISCH_REFERRAL_AGENCY_DESC as DISCHARGE_REFERRAL_AGENCY_DESCRIPTION ,
    REFERRAL_AGENCY_DESC as REFERRAL_AGENCY_DESCRIPTION ,
    HSP_ENC_DISPOSTION_DESC as HSP_ENCOUNTER_DISPOSITION_DESCRIPTION ,
    DISPOSITION_KEY ,
    ER_AREA_DESC as ER_AREA_DESCRIPTION ,
    ER_ENCOUNTER_TYPE_DESC as ER_ENCOUNTER_TYPE_DESCRIPTION ,
    ERADMISSION_DATEKEY as ER_ADMISSION_DATE ,
    ADTARRIVAL_DATEKEY as ADT_ARRIVAL_DATE ,
    EVALEND_DATEKEY as EVAL_END_DATE ,
    EVALSTART_DATEKEY as EVAL_START_DATE ,
    TO_NUMBER(TO_CHAR(FINAL_ERVISITS.ARRIVALEVENTDT, 'YYYYMMDD')) AS ARRIVAL_EVENT_DATE ,
    DISCHARGED_DATEKEY as DISCHARGED_DATE ,
    SEENBYMD_DATEKEY as SEEN_BY_MD_DATE ,
    TRIAGED_DATEKEY as TRIAGED_DATE_KEY ,
    ARRIVALEVENTFACILITYID as ARRIVAL_EVENT_FACILITY_ID ,
    NATIVEARRIVALFACILITYID as NATIVE_ARRIVAL_FACILITY_ID ,
    NATIVEARRIVALEVENTDEPTID as NATIVE_ARRIVAL_EVENT_DEPARTMENT_ID ,
    ARRIVALEVENTDEPTID as ARRIVAL_EVENT_DEPARTMENT_ID ,
    NATIVEEPISODEID as NATIVE_EPISODE_ID ,
    --OPERATION_TIMESTAMP ,
    --OPERATION_TYPE ,
    CURRENTLYINED as CURRENTLY_IN_ED ,
    NATIVEHSPENCDISPOSITIONID as NATIVE_HSP_ENCOUNTER_DISPOSITION_ID ,
    HSPENCDISPOSITIONID as HSP_ENCOUNTER_DISPOSITION_ID ,
    ADTCONFSTATUSABBR as ADT_CONF_STATUS_ABBREVIATION ,
    ADTCONFSTATUSID as ADT_CONF_STATUS_ID ,
    ADTSTATUSABBR as ADT_STATUS_ABBREVIATION ,
    'CLARITY' as Source_System,
    --ENCOUNTER_ID ,
    'EPIC' AS DATA_SOURCE_NAME ,
	LAST_MODIFIED_DATE ,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }} FROM FINAL_ERVISITS 

{% if is_incremental() %}
    WHERE FINAL_ERVISITS.LAST_MODIFIED_DATE >= (
        select COALESCE(max(FACT_ER_ENCOUNTER.LAST_MODIFIED_DATE), TO_TIMESTAMP('1900-01-01'))
        from {{ this }}
    )
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
