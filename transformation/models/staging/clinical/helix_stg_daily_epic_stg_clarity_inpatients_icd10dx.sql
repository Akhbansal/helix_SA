--Model to load incremental data from STG_CLINICAL_INPATIENTS_ICD10DX
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_INPATIENTS_ICD10DX',
    unique_key=['ICD10DX_POS','NATIVE_INPATIENT_ID','DIAGNOSIS_TYPE_ID','ICD10DX_CODE'],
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
 
 
 with INPAT_ENCOUNTERS AS
   
   --  valid Inpatient Encounters
   (
	SELECT ENC1.pat_enc_csn_id
	FROM   {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} ENC1
		   JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} ADT_ADM
			 ON ADT_ADM.pat_enc_csn_id = ENC1.pat_enc_csn_id
				AND ADT_ADM.delete_time IS NULL
				AND ENC1.inp_adm_event_id = ADT_ADM.event_id
	WHERE  ENC1.inp_adm_date IS NOT NULL
		   AND ENC1.hosp_admsn_time IS NOT NULL
		   AND ENC1.adt_patient_stat_c <> 6 
   ),
   UPDATED_ACCOUNTS as
   -- Account IDs or recently updated accounts or Encounters
   (
         --SELECT HSP_ACCOUNT_ID from HSP_ACCT_LAST_UPDATE@clrprod
         -- where INST_OF_UPDATE_DTTM>=to_date('$$StartDate', 'mm/dd/yyyy hh24:mi:ss')
         -- AND INST_OF_UPDATE_DTTM<=to_date('$$EndDate', 'mm/dd/yyyy hh24:mi:ss')
      --UNION
         SELECT enc.HSP_ACCOUNT_ID from 
         -- $$clrmmcust_schema.CDC_PAT_ENC_HSP cr                  -- EPIC Upgrade 7-17-2020, CR_STAT_ALTER Replacement
		 {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp
         INNER JOIN 
         {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc
		 on enc.HSP_ACCOUNT_ID=hsp.HSP_ACCOUNT_ID
         -- ON cr.PAT_ENC_CSN_ID = enc.PAT_ENC_CSN_ID
            -- WHERE CR_UPD_DATE>=to_date('$$StartDate', 'mm/dd/yyyy hh24:mi:ss')
            -- AND CR_UPD_DATE<=to_date('$$EndDate', 'mm/dd/yyyy hh24:mi:ss')
   )	
, INPAT_SQ1 AS (
      SELECT DISTINCT hsp.HSP_ACCOUNT_ID AS HSP_ACCOUNT_ID ,
                dxl.LINE AS LINE ,
                dxl.DX_ID AS DX_ID ,
                edg.CURRENT_ICD10_LIST AS CURRENT_ICD10_LIST ,
                nvl(nvl(hsp.INIT_CODING_DATE, CODING_DATETIME), hsp.RECORD_CREATE_DATE) AS INIT_CODING_DATE ,
                to_char(dxl.FINAL_DX_POA_C) AS FINAL_DX_POA_C ,
                dxl.FINAL_DX_SOI_C AS FINAL_DX_SOI_C ,
                dxl.FINAL_DX_ROM_C AS FINAL_DX_ROM_C ,
                enc1.PAT_ENC_CSN_ID AS PAT_ENC_CSN_ID,
				dxl.LAST_MODIFIED_DATE
FROM {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_DX_LIST') }} dxl
JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.HSP_ACCOUNT_ID=dxl.HSP_ACCOUNT_ID 
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} edg ON edg.DX_ID=dxl.DX_ID
JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc1 ON enc1.HSP_ACCOUNT_ID=dxl.HSP_ACCOUNT_ID
WHERE hsp.HSP_ACCOUNT_ID IN
    (SELECT HSP_ACCOUNT_ID
     FROM UPDATED_ACCOUNTS)
  AND enc1.PAT_ENC_CSN_ID IN
    (SELECT PAT_ENC_CSN_ID
     FROM INPAT_ENCOUNTERS)--AND  enc1.PAT_ENC_CSN_ID = '85027610015'

  AND dxl.LINE = 7
UNION ALL
SELECT DISTINCT hsp.HSP_ACCOUNT_ID AS HSP_ACCOUNT_ID,
                dxl.LINE AS LINE,
                dxl.ADMIT_DX_ID AS DX_ID,
                edg.CURRENT_ICD10_LIST AS CURRENT_ICD10_LIST,
                nvl(nvl(hsp.INIT_CODING_DATE, CODING_DATETIME), hsp.RECORD_CREATE_DATE) AS INIT_CODING_DATE,
                '!' AS FINAL_DX_POA_C,
                NULL AS FINAL_DX_SOI_C,
                NULL AS FINAL_DX_ROM_C ,
                enc1.PAT_ENC_CSN_ID AS PAT_ENC_CSN_ID,
				dxl.LAST_MODIFIED_DATE
FROM {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_ADMIT_DX') }} dxl
JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT')}} hsp ON hsp.HSP_ACCOUNT_ID=dxl.HSP_ACCOUNT_ID
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} edg ON edg.DX_ID=dxl.ADMIT_DX_ID
JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc1 ON enc1.HSP_ACCOUNT_ID=dxl.HSP_ACCOUNT_ID
WHERE hsp.HSP_ACCOUNT_ID IN
    (SELECT HSP_ACCOUNT_ID
     FROM UPDATED_ACCOUNTS)
  AND enc1.PAT_ENC_CSN_ID IN
    (SELECT PAT_ENC_CSN_ID
     FROM INPAT_ENCOUNTERS)--AND  enc1.PAT_ENC_CSN_ID = '85027610015'

  AND dxl.LINE = 7
)
--SELECT * FROM inpat_sq11


,EXPRSN1 AS 
(
    SELECT DISTINCT
    TO_CHAR(TO_NUMBER(INPAT_SQ1_1.HSP_ACCOUNT_ID)) AS NativeAcctNumID
    ,INPAT_SQ1_1.LINE AS Icd10dxPos
    ,INPAT_SQ1_1.CURRENT_ICD10_LIST AS Icd10DxCode
    ,TO_CHAR(TO_NUMBER(INPAT_SQ1_1.DX_ID)) AS NativeIcd10dxID
    -- IIF(FINAL_DX_POA_C='!','A',IIF(Icd10dxPos=1,'P','S'))
    ,CASE WHEN INPAT_SQ1_1.FINAL_DX_POA_C='!' THEN 'A'
          WHEN INPAT_SQ1_1.LINE = 1 THEN 'P' ELSE 'S' END AS NativeDiagnosisTypeID
    ,INPAT_SQ1_1.FINAL_DX_POA_C AS NativePresentOnAdmissionID
    ,INPAT_SQ1_1.INIT_CODING_DATE AS SourceDate
    ,TO_CHAR(TO_NUMBER(INPAT_SQ1_1.FINAL_DX_SOI_C)) AS NativeSeverityOfIllnessID
    ,TO_CHAR(TO_NUMBER(INPAT_SQ1_1.FINAL_DX_ROM_C)) AS NativeRiskOfMortalityID
    ,TO_CHAR(TO_NUMBER(INPAT_SQ1_1.PAT_ENC_CSN_ID)) AS NativeEncounterID
    ,'35' AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
	,LAST_MODIFIED_DATE
    FROM INPAT_SQ1 INPAT_SQ1_1
)

,EXPRSN2 AS(
    SELECT DISTINCT
    Inpatients1.INPATIENT_ID_SK AS lkp_InpatientID
  
    ,EXPRSN1_1.NativeEncounterID AS NativeInpatientID
    --, AS lkp_UpdateKey
    ,EXPRSN1_1.Icd10dxPos AS Icd10dxPos
    ,EXPRSN1_1.Icd10DxCode AS Icd10DxCode
    ,LookupICD10DX1.ICD10DX_ID AS Icd10dxID
    ,EXPRSN1_1.NativeIcd10dxID AS NativeIcd10dxID
    ,LookupDiagnosisType1.DIAGNOSIS_TYPE_ID AS DiagnosisTypeID
    ,EXPRSN1_1.NativeDiagnosisTypeID AS NativeDiagnosisTypeID
    ,EXPRSN1_1.NativePresentOnAdmissionID AS NativePresentOnAdmissionID
    ,EXPRSN1_1.SourceDate AS SourceDate
    ,XwalkEpicPresentOnAdmission1.Present_On_Admission_ID AS PresentOnAdmissionID
    ,LookupSeverityOfIllness1.NATIVE_ILLNESS_SEVERITY_ID  AS SeverityOfIllnessID
    ,EXPRSN1_1.NativeSeverityOfIllnessID AS NativeSeverityOfIllnessID
    ,LookupRiskOfMortality1.MORTALITY_RISK_ID AS RiskOfMortalityID
    ,EXPRSN1_1.NativeRiskOfMortalityID AS NativeRiskOfMortalityID
    ,EXPRSN1_1.NativeAcctNumID AS NativeAcctNumID
    -- , AS EDW_DELETE_FLG
    -- , AS EDW_DELETE_DTTM
    ,LookupChargeLineBillSystem1.BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,EXPRSN1_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID 
	,EXPRSN1_1.LAST_MODIFIED_DATE

    
    FROM EXPRSN1 EXPRSN1_1
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DIAGNOSIS_TYPE') }} LookupDiagnosisType1
    ON EXPRSN1_1.NativeDiagnosisTypeID = LookupDiagnosisType1.NATIVE_DIAGNOSIS_TYPE_ID 
    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER') }} WHERE data_source_name='EPIC') Inpatients1 
    ON EXPRSN1_1.NativeEncounterID = Inpatients1.NATIVE_INPATIENT_ID 
   
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ICD10DX') }} LookupICD10DX1 ON EXPRSN1_1.Icd10DxCode = LookupICD10DX1.ICD10DX_CODE_DECIMAL 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_EPIC_PRESENT_ON_ADMISSION') }} XwalkEpicPresentOnAdmission1
    ON EXPRSN1_1.NativePresentOnAdmissionID = XwalkEpicPresentOnAdmission1.DX_POA_C 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_ILLNESS_SEVERITY') }} LookupSeverityOfIllness1
    ON EXPRSN1_1.NativeSeverityOfIllnessID = LookupSeverityOfIllness1.NATIVE_ILLNESS_SEVERITY_ID  
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_MORTALITY_RISK') }} LookupRiskOfMortality1
    ON EXPRSN1_1.NativeRiskOfMortalityID = LookupRiskOfMortality1.NATIVE_MORTALITY_RISK_ID 
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_CHARGE_BILLING_SYSTEM') }} LookupChargeLineBillSystem1
    ON EXPRSN1_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID = LookupChargeLineBillSystem1.NATIVE_BILLING_SYSTEM_ID 
)

,EXPR2_DIG_ID AS 
(
    SELECT DISTINCT
    InpatientsIcd10dx1.INPATIENTS_ICD10DX_ID AS lkp_InPatientsIcd10dxID 
    ,EXPRSN2_1.lkp_InpatientID AS lkp_InpatientID
    ,EXPRSN2_1.NativeInpatientID AS NativeInpatientID
    ,InpatientsIcd10dx1.Update_Key AS lkp_UpdateKey
    ,EXPRSN2_1.Icd10dxPos AS Icd10dxPos
    ,EXPRSN2_1.Icd10DxCode AS Icd10DxCode
    ,EXPRSN2_1.Icd10dxID AS Icd10dxID
    ,EXPRSN2_1.NativeIcd10dxID AS NativeIcd10dxID
    ,EXPRSN2_1.DiagnosisTypeID AS DiagnosisTypeID
    ,EXPRSN2_1.NativeDiagnosisTypeID AS NativeDiagnosisTypeID
    ,EXPRSN2_1.NativePresentOnAdmissionID AS NativePresentOnAdmissionID
    ,EXPRSN2_1.SourceDate AS SourceDate
    ,EXPRSN2_1.PresentOnAdmissionID AS PresentOnAdmissionID
    ,EXPRSN2_1.SeverityOfIllnessID  AS SeverityOfIllnessID
    ,EXPRSN2_1.NativeSeverityOfIllnessID AS NativeSeverityOfIllnessID
    ,EXPRSN2_1.RiskOfMortalityID AS RiskOfMortalityID
    ,EXPRSN2_1.NativeRiskOfMortalityID AS NativeRiskOfMortalityID
    ,EXPRSN2_1.NativeAcctNumID AS NativeAcctNumID
    ,InpatientsIcd10dx1.ETL_DELETE_FLG AS EDW_DELETE_FLG
    ,InpatientsIcd10dx1.ETL_DELETE_DTTM AS EDW_DELETE_DTTM
    ,EXPRSN2_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,EXPRSN2_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID 
	,EXPRSN2_1.LAST_MODIFIED_DATE
    FROM EXPRSN2 EXPRSN2_1

    LEFT JOIN (SELECT * FROM {{ source('helix_analytics_de_proj_stg','STG_CLINICAL_INPATIENTS_ICD10DX') }} 
    WHERE DATA_SOURCE_NAME='EPIC' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='35')InpatientsIcd10dx1 
    ON EXPRSN2_1.NativeInpatientID = InpatientsIcd10dx1.NATIVE_INPATIENT_ID 
    AND EXPRSN2_1.Icd10dxPos = InpatientsIcd10dx1.ICD10DX_POS 
    AND EXPRSN2_1.DiagnosisTypeID = InpatientsIcd10dx1.DIAGNOSIS_TYPE_ID 
)

,INPAT_ENCOUNTERS as
--  valid Inpatient Encounters
(
select DISTINCT enc1.pat_enc_csn_id from {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc1
join {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ADT') }} adt_adm 
  on adt_adm.PAT_ENC_CSN_ID = enc1.PAT_ENC_CSN_ID 
  and adt_adm.DELETE_TIME IS NULL
  and  enc1.INP_ADM_EVENT_ID = adt_adm.event_id
where  enc1.INP_ADM_DATE is not null
and enc1.HOSP_ADMSN_TIME  is not NULL
and enc1.ADT_PATIENT_STAT_C <> 6
),
UPDATED_ACCOUNTS as
 -- Account IDs or recently updated accounts or Encounters
(
      --SELECT HSP_ACCOUNT_ID from HSP_ACCT_LAST_UPDATE@clrprod
    --   where INST_OF_UPDATE_DTTM>=to_date('$$StartDate', 'mm/dd/yyyy hh24:mi:ss')
    --    AND INST_OF_UPDATE_DTTM<=to_date('$$EndDate', 'mm/dd/yyyy hh24:mi:ss')
    --UNION
       SELECT enc.HSP_ACCOUNT_ID from 
    --    $$clrmmcust_schema.CDC_PAT_ENC_HSP cr                 -- EPIC Upgrade 7-17-2020, CR_STAT_ALTER Replacement
    --    INNER JOIN 
       {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp
         INNER JOIN 
         {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc
		 on enc.HSP_ACCOUNT_ID=hsp.HSP_ACCOUNT_ID
    --    ON cr.PAT_ENC_CSN_ID = enc.PAT_ENC_CSN_ID
        --   WHERE CR_UPD_DATE>=to_date('$$StartDate', 'mm/dd/yyyy hh24:mi:ss')
        --   AND CR_UPD_DATE<=to_date('$$EndDate', 'mm/dd/yyyy hh24:mi:ss')
)
 ,INPAT_SQ2 AS(	
		 SELECT DISTINCT TO_CHAR(TO_NUMBER(enc1.PAT_ENC_CSN_ID)) AS NativeInpatientID
		FROM {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_DX_LIST') }} dxl
		JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.HSP_ACCOUNT_ID=dxl.HSP_ACCOUNT_ID --LEFT JOIN ZC_ACCT_BASECLS_HA bc ON hsp.ACCT_BASECLS_HA_C=bc.ACCT_BASECLS_HA_C

		LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} edg ON edg.DX_ID=dxl.DX_ID
		JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP') }} enc1 ON enc1.HSP_ACCOUNT_ID=dxl.HSP_ACCOUNT_ID
		WHERE hsp.HSP_ACCOUNT_ID IN
			(SELECT HSP_ACCOUNT_ID
			 FROM UPDATED_ACCOUNTS)
		  AND enc1.PAT_ENC_CSN_ID IN
			(SELECT PAT_ENC_CSN_ID
			 FROM INPAT_ENCOUNTERS)--AND  enc1.PAT_ENC_CSN_ID = '85027610015'

		  AND dxl.LINE = 7
		UNION ALL
		SELECT DISTINCT TO_CHAR(TO_NUMBER(enc1.PAT_ENC_CSN_ID)) AS NativeInpatientID
		FROM {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCT_ADMIT_DX') }} dxl
		JOIN {{ source('helix_analytics_de_proj_raw','RAW_HSP_ACCOUNT') }} hsp ON hsp.HSP_ACCOUNT_ID=dxl.HSP_ACCOUNT_ID --LEFT JOIN ZC_ACCT_BASECLS_HA bc ON hsp.ACCT_BASECLS_HA_C=bc.ACCT_BASECLS_HA_C
		LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EDG') }} edg ON edg.DX_ID=dxl.ADMIT_DX_ID --LEFT JOIN ZC_ACCT_BASECLS_HA ba ON ba.ACCT_BASECLS_HA_C=hsp.ACCT_BASECLS_HA_C

		JOIN {{ source('helix_analytics_de_proj_raw','RAW_PAT_ENC_HSP')}} enc1 ON enc1.HSP_ACCOUNT_ID=dxl.HSP_ACCOUNT_ID
		WHERE hsp.HSP_ACCOUNT_ID IN
			(SELECT HSP_ACCOUNT_ID
			 FROM UPDATED_ACCOUNTS)
		  AND enc1.PAT_ENC_CSN_ID IN
			(SELECT PAT_ENC_CSN_ID
			 FROM INPAT_ENCOUNTERS)--AND  enc1.PAT_ENC_CSN_ID = '85027610015'

		  AND dxl.LINE = 7
)

,INPAT_SQ3 AS
(
   
    SELECT DISTINCT INPATIENTS_ICD10DX_ID as InPatientsIcd10dxID, INPATIENT_ID as InpatientID, NATIVE_INPATIENT_ID as NativeInpatientID FROM {{ source('helix_analytics_de_proj_stg','STG_CLINICAL_INPATIENTS_ICD10DX') }}  
    WHERE DATA_SOURCE_NAME='EPIC' and ETL_DELETE_FLG='N' and NATIVE_CHG_LINE_BILL_SYSTEM_ID='35'
)

,EXPR_INPAT_VISITSICD10DX AS 
(
    SELECT DISTINCT
    lkp_ArchievePatients_Arch_check.NativeInpatientID AS NativeInpatientID_Archived
    ,lkp_Inpatients_Arch_check.InpatientID AS InpatientID_NotArchived
    ,INPAT_SQ3_1.InPatientsIcd10dxID AS InPatientsIcd10dxID
    ,INPAT_SQ3_1.InpatientID AS InpatientID
    ,INPAT_SQ3_1.NativeInpatientID AS NativeInpatientID

    FROM INPAT_SQ3 INPAT_SQ3_1

    LEFT JOIN (SELECT NATIVE_INPATIENT_ID as NativeInpatientID FROM {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER')}} WHERE NATIVE_INPATIENT_ID<>NATIVE_ACCOUNT_NUMBER_ID) lkp_ArchievePatients_Arch_check 
	    ON INPAT_SQ3_1.NativeInpatientID = lkp_ArchievePatients_Arch_check.NativeInpatientID 
    LEFT JOIN (SELECT INPATIENT_ID_SK as InpatientID, NATIVE_INPATIENT_ID as NativeInpatientID FROM {{ source('helix_analytics_de_proj_cdw','FACT_INPATIENT_ENCOUNTER') }} WHERE DATA_SOURCE_NAME='EPIC') lkp_Inpatients_Arch_check 
     ON INPAT_SQ3_1.NativeInpatientID = lkp_Inpatients_Arch_check.NativeInpatientID     
)

,JOINER1 AS 
(
    SELECT DISTINCT
    INPAT_SQ2_1.NativeInpatientID AS NativeInpatientID
    ,EXPR_INPAT_VISITSICD10DX1.InPatientsIcd10dxID AS InPatientsIcd10dxID_del
    ,EXPR_INPAT_VISITSICD10DX1.NativeInpatientID_Archived AS NativeInpatientID_Archived
    ,EXPR_INPAT_VISITSICD10DX1.InpatientID_NotArchived AS InpatientID_NotArchived
    FROM EXPR_INPAT_VISITSICD10DX EXPR_INPAT_VISITSICD10DX1 
    LEFT JOIN INPAT_SQ2 INPAT_SQ2_1 ON EXPR_INPAT_VISITSICD10DX1.NativeInpatientID = INPAT_SQ2_1.NativeInpatientID
    WHERE INPAT_SQ2_1.NativeInpatientID IS NOT NULL
)

,JOINER2 AS 
(
    SELECT DISTINCT 
    EXPR2_DIG_ID_1.lkp_InPatientsIcd10dxID AS lkp_InPatientsIcd10dxID 
    ,EXPR2_DIG_ID_1.lkp_InpatientID AS lkp_InpatientID
    ,EXPR2_DIG_ID_1.NativeInpatientID AS NativeInpatientID
    ,EXPR2_DIG_ID_1.lkp_UpdateKey AS lkp_UpdateKey
    ,EXPR2_DIG_ID_1.Icd10dxPos AS Icd10dxPos
    ,EXPR2_DIG_ID_1.Icd10DxCode AS Icd10DxCode
    ,EXPR2_DIG_ID_1.Icd10dxID AS Icd10dxID
    ,EXPR2_DIG_ID_1.NativeIcd10dxID AS NativeIcd10dxID
    ,EXPR2_DIG_ID_1.DiagnosisTypeID AS DiagnosisTypeID
    ,EXPR2_DIG_ID_1.NativeDiagnosisTypeID AS NativeDiagnosisTypeID
    ,EXPR2_DIG_ID_1.NativePresentOnAdmissionID AS NativePresentOnAdmissionID
    ,EXPR2_DIG_ID_1.SourceDate AS SourceDate
    ,EXPR2_DIG_ID_1.PresentOnAdmissionID AS PresentOnAdmissionID
    ,EXPR2_DIG_ID_1.SeverityOfIllnessID  AS SeverityOfIllnessID
    ,EXPR2_DIG_ID_1.NativeSeverityOfIllnessID AS NativeSeverityOfIllnessID
    ,EXPR2_DIG_ID_1.RiskOfMortalityID AS RiskOfMortalityID
    ,EXPR2_DIG_ID_1.NativeRiskOfMortalityID AS NativeRiskOfMortalityID
    ,EXPR2_DIG_ID_1.NativeAcctNumID AS NativeAcctNumID
    ,EXPR2_DIG_ID_1.EDW_DELETE_FLG AS trgt_EDW_DELETE_FLG
    ,EXPR2_DIG_ID_1.EDW_DELETE_DTTM AS trgt_EDW_DELETE_DTTM
    ,EXPR2_DIG_ID_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,EXPR2_DIG_ID_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID 
    ,JOINER1_1.InPatientsIcd10dxID_del AS InPatientsIcd10dxID_del
    ,JOINER1_1.NativeInpatientID_Archived AS NativeInpatientID_Archived
    ,JOINER1_1.InpatientID_NotArchived AS InpatientID_NotArchived
	,EXPR2_DIG_ID_1.LAST_MODIFIED_DATE
    FROM EXPR2_DIG_ID EXPR2_DIG_ID_1
    FULL JOIN JOINER1 JOINER1_1 ON EXPR2_DIG_ID_1.lkp_InPatientsIcd10dxID = JOINER1_1.InPatientsIcd10dxID_del
)

,EXPRSN3 AS 
(
    SELECT 
    JOINER2_1.lkp_InpatientID AS InpatientID
    ,JOINER2_1.Icd10dxPos AS Icd10dxPos
    ,JOINER2_1.NativeInpatientID AS NativeInpatientID
    ,JOINER2_1.Icd10dxCode AS Icd10dxCode
    ,JOINER2_1.Icd10dxID AS Icd10dxID
    ,JOINER2_1.NativeIcd10dxID AS NativeIcd10dxID
    ,JOINER2_1.DiagnosisTypeID AS DiagnosisTypeID
    ,JOINER2_1.NativeDiagnosisTypeID AS NativeDiagnosisTypeID
    ,JOINER2_1.NativePresentOnAdmissionID AS NativePresentOnAdmissionID
    ,JOINER2_1.SourceDate AS SourceDate
    ,JOINER2_1.PresentOnAdmissionID AS PresentOnAdmissionID
    --, AS UpdateKey
    ,JOINER2_1.SeverityOfIllnessID AS SeverityOfIllnessID
    ,JOINER2_1.NativeSeverityOfIllnessID AS NativeSeverityOfIllnessID
    ,JOINER2_1.RiskOfMortalityID AS RiskOfMortality
    ,JOINER2_1.NativeRiskOfMortalityID AS NativeRiskOfMortality
    ,JOINER2_1.NativeAcctNumID AS NativeAcctNumID
    ,CASE WHEN JOINER2_1.NativeInpatientID_Archived IS NOT NULL AND JOINER2_1.InpatientID_NotArchived IS NULL THEN 'Y'
          WHEN JOINER2_1.InPatientsIcd10dxID_del IS NOT NULL AND JOINER2_1.lkp_InPatientsIcd10dxID IS NULL THEN 'Y'
          ELSE 'N' END AS ETL_DELETE_FLG
    ,JOINER2_1.trgt_EDW_DELETE_DTTM AS trgt_EDW_DELETE_DTTM
    ,JOINER2_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,JOINER2_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,NULL AS NATIVE_TRANSACTION_ID
	,JOINER2_1.LAST_MODIFIED_DATE
    FROM JOINER2 JOINER2_1

)
,
DELETE_DTTM AS 
(
        SELECT 
    EXPRSN3_1.InpatientID AS InpatientID
    ,EXPRSN3_1.Icd10dxPos AS Icd10dxPos
    ,EXPRSN3_1.NativeInpatientID AS NativeInpatientID
    ,EXPRSN3_1.Icd10dxCode AS Icd10dxCode
    ,EXPRSN3_1.Icd10dxID AS Icd10dxID
    ,EXPRSN3_1.NativeIcd10dxID AS NativeIcd10dxID
    ,EXPRSN3_1.DiagnosisTypeID AS DiagnosisTypeID
    ,EXPRSN3_1.NativeDiagnosisTypeID AS NativeDiagnosisTypeID
    ,EXPRSN3_1.NativePresentOnAdmissionID AS NativePresentOnAdmissionID
    ,EXPRSN3_1.SourceDate AS SourceDate
    ,EXPRSN3_1.PresentOnAdmissionID AS PresentOnAdmissionID
    --,EXPRSN3_1.SourceSystem AS SourceSystem
    --, AS UpdateKey
    ,EXPRSN3_1.SeverityOfIllnessID AS SeverityOfIllnessID
    ,EXPRSN3_1.NativeSeverityOfIllnessID AS NativeSeverityOfIllnessID
    ,EXPRSN3_1.RiskOfMortality AS RiskOfMortality
    ,EXPRSN3_1.NativeRiskOfMortality AS NativeRiskOfMortality 
    ,EXPRSN3_1.NativeAcctNumID AS NativeAcctNumID
    -- IIF(isnull(NativeInpatientID_Archived)=FALSE and isnull(InpatientID_NotArchived)=TRUE ,'Y',
    -- IIF(isnull(InPatientsIcd10dxID_del)=FALSE and isnull(lkp_InPatientsIcd10dxID)=TRUE,'Y','N'))
    ,EXPRSN3_1.ETL_DELETE_FLG AS ETL_DELETE_FLG

    ,CASE WHEN EXPRSN3_1.ETL_DELETE_FLG = 'Y' AND EXPRSN3_1.trgt_EDW_DELETE_DTTM IS NULL THEN CURRENT_DATE()
        WHEN EXPRSN3_1.ETL_DELETE_FLG = 'Y' AND EXPRSN3_1.trgt_EDW_DELETE_DTTM IS NOT NULL THEN EXPRSN3_1.trgt_EDW_DELETE_DTTM
        ELSE NULL END AS ETL_DELETE_DTTM
    ,EXPRSN3_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,EXPRSN3_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,EXPRSN3_1.NATIVE_TRANSACTION_ID AS NATIVE_TRANSACTION_ID
	,EXPRSN3_1.LAST_MODIFIED_DATE
    FROM EXPRSN3 EXPRSN3_1
)

,FINAL_INPAT10DX AS 
(
    SELECT DISTINCT 
	
    DELETE_DTTM_1.InpatientID AS InpatientID
    ,DELETE_DTTM_1.Icd10dxPos AS Icd10dxPos
    ,DELETE_DTTM_1.NativeInpatientID AS NativeInpatientID
    ,DELETE_DTTM_1.Icd10dxCode AS Icd10dxCode
    ,DELETE_DTTM_1.Icd10dxID AS Icd10dxID
    ,DELETE_DTTM_1.NativeIcd10dxID AS NativeIcd10dxID
    ,DELETE_DTTM_1.DiagnosisTypeID AS DiagnosisTypeID
    ,DELETE_DTTM_1.NativeDiagnosisTypeID AS NativeDiagnosisTypeID
    ,DELETE_DTTM_1.NativePresentOnAdmissionID AS NativePresentOnAdmissionID
    ,DELETE_DTTM_1.SourceDate AS SourceDate
    ,DELETE_DTTM_1.PresentOnAdmissionID AS PresentOnAdmissionID
    ,MD5(RTRIM(DELETE_DTTM_1.InpatientID || '~' ||DELETE_DTTM_1.Icd10dxPos || '~' ||DELETE_DTTM_1.NativeInpatientID || '~' ||DELETE_DTTM_1.Icd10dxCode || '~' ||DELETE_DTTM_1.Icd10dxID || '~' ||DELETE_DTTM_1.NativeIcd10dxID || '~' ||DELETE_DTTM_1.DiagnosisTypeID || '~' ||DELETE_DTTM_1.NativeDiagnosisTypeID || '~' ||DELETE_DTTM_1.NativePresentOnAdmissionID|| '~' ||DELETE_DTTM_1.PresentOnAdmissionID|| '~' ||DELETE_DTTM_1.SeverityOfIllnessID|| '~' ||DELETE_DTTM_1.NativeSeverityOfIllnessID|| '~' ||DELETE_DTTM_1.RiskOfMortality|| '~' ||DELETE_DTTM_1.NativeRiskOfMortality|| '~' ||DELETE_DTTM_1.CHARGE_LINE_BILLING_SYSTEM_ID|| '~' ||DELETE_DTTM_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID|| '~' ||DELETE_DTTM_1.ETL_DELETE_FLG|| '~' ||DELETE_DTTM_1.ETL_DELETE_DTTM,'~')) AS UPDATEKEY
    ,DELETE_DTTM_1.SeverityOfIllnessID AS SeverityOfIllnessID
    ,DELETE_DTTM_1.NativeSeverityOfIllnessID AS NativeSeverityOfIllnessID
    ,DELETE_DTTM_1.RiskOfMortality AS RiskOfMortality
    ,DELETE_DTTM_1.NativeRiskOfMortality AS NativeRiskOfMortality
    ,DELETE_DTTM_1.NativeAcctNumID AS NativeAcctNumID
    ,DELETE_DTTM_1.ETL_DELETE_FLG AS ETL_DELETE_FLG
    ,DELETE_DTTM_1.ETL_DELETE_DTTM AS ETL_DELETE_DTTM
    ,DELETE_DTTM_1.CHARGE_LINE_BILLING_SYSTEM_ID AS CHARGE_LINE_BILLING_SYSTEM_ID
    ,DELETE_DTTM_1.NATIVE_CHG_LINE_BILL_SYSTEM_ID AS NATIVE_CHG_LINE_BILL_SYSTEM_ID
    ,DELETE_DTTM_1.NATIVE_TRANSACTION_ID AS NATIVE_TRANSACTION_ID
	,DELETE_DTTM_1.LAST_MODIFIED_DATE
    FROM DELETE_DTTM DELETE_DTTM_1
)
SELECT 'INPATIENTS' AS ENCOUNTER_TYPE,
	HELIX_DB_STG_DEV.STG_CLINICAL.SEQ_ICD10DXID.NEXTVAL AS INPATIENTS_ICD10DX_ID,
    INPATIENTID AS INPATIENT_ID ,
    ICD10DXPOS AS ICD10DX_POS ,
    NATIVEINPATIENTID AS NATIVE_INPATIENT_ID ,
    ICD10DXCODE AS ICD10DX_CODE ,
    ICD10DXID AS ICD10DX_ID ,
    NATIVEICD10DXID AS NATIVE_ICD10DX_ID ,
    DIAGNOSISTYPEID AS DIAGNOSIS_TYPE_ID ,
    NATIVEDIAGNOSISTYPEID AS NATIVE_DIAGNOSIS_TYPE_ID ,
    NULL AS BPOA ,
    SOURCEDATE AS SOURCE_DATE ,
    NATIVEPRESENTONADMISSIONID AS NATIVE_PRESENT_ON_ADMISSION_ID,
	PRESENTONADMISSIONID AS PRESENT_ON_ADMISSION_ID,
	UPDATEKEY  AS UPDATE_KEY,	
	SEVERITYOFILLNESSID AS ILLNESS_SEVERITY_ID ,
    NATIVESEVERITYOFILLNESSID AS NATIVE_ILLNESS_SEVERITY_ID ,
    RISKOFMORTALITY AS MORTALITY_RISK_ID ,
    NATIVERISKOFMORTALITY AS NATIVE_MORTALITY_RISK_ID ,
    NATIVEACCTNUMID AS NATIVE_ACCT_NUM_ID ,
    ETL_DELETE_FLG ,
    ETL_DELETE_DTTM ,
    CHARGE_LINE_BILLING_SYSTEM_ID ,
    NATIVE_CHG_LINE_BILL_SYSTEM_ID ,
    NATIVE_TRANSACTION_ID ,
	'EPIC' AS DATA_SOURCE_NAME,
	LAST_MODIFIED_DATE,
    '' as DIAGNOSIS_SOURCE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
		
	FROM FINAL_INPAT10DX
	
{% if is_incremental() %}
    WHERE FINAL_INPAT10DX.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLINICAL_INPATIENTS_ICD10DX.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	