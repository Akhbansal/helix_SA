
--Model to load incremental data from STG_CLARITY_CANCER_MED_ONC_TREATMENT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_CANCER_MED_ONC_TREATMENT',
    unique_key='PAT_MRN_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ORDER_MED'),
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

WITH CTE AS(
    select
    PAT_MRN_ID, PAT_NAME, PAT_ENC_CSN_ID, ENC_TYPE_C, ENCOUNTER_TYPE, CONTACT_DATE, VISIT_ID, VISIT_TYPE, APPT_STATUS, PROV_ID, PROV_NAME, PROV_TYPE, ORDERING_DATE, ORDER_MED_ID, ORDER_DESC, AUTHORIZING_PROV_ID, AUTHORIZING_PROV_NAME, AUTHORIZING_PROV_TYPE, GROUPER_ID, GROUPER_NAME, MEDICATION_ID, MED_NAME, MAR_ROUTE, TAKEN_TIME, MAR_ACTION, TREATMENT_TYPE, MED_TYPE, DX_CODE, CANCER_STAGE, TREATMENT_PLAN_ID, TREATMENT_PLAN_NAME, PROTOCOL_ID, PROTOCOL_NAME, BIRTH_DATE, AGE, SEX, ADDRESS, CITY, STATE, LOC_ID, LOC_NAME, DEPARTMENT_ID, DEPARTMENT_NAME, INPATIENT_DEPT_YN, SERV_AREA_ID, SERV_AREA_NAME, PAYOR_ID, PAYOR_NAME, COUNTY, CREATED_ON_TM, ORDER_INST,LAST_MODIFIED_DATE
    from
    (
    SELECT distinct
        pat.PAT_MRN_ID,
        pat.PAT_NAME,
    ----Encounter------------------------------------
        om.PAT_ENC_CSN_ID,
        hsp.ENC_TYPE_C,
        ent.NAME AS Encounter_type,
        hsp.CONTACT_DATE,
    --  D.DATEKEY AS CONTACT_DATE_KEY, -- Added on 11/6 to replace SUBSTR
    --om.ORDER_INST, -- removed on 1/30
        prc.PRC_ID AS VISIT_ID,-- Added alias on 11/6
        prc.PRC_NAME AS Visit_Type,
        aps.NAME AS Appt_status,
        ser.PROV_ID,
        ser.PROV_NAME,
        ser.PROV_TYPE,--Added on 10/17
    ----Med order-----------------------------------------------
        om.ORDERING_DATE, --Added on 10/17
    --    D2.DATEKEY AS ORDERING_DATE_KEY, -- Added on 11/6 to replace SUBSTR
        om.ORDER_MED_ID,
        om.DESCRIPTION AS Order_desc,
        ser2.PROV_ID AS AUTHORIZING_PROV_ID ,--Added on 10/17
        ser2.PROV_NAME AS AUTHORIZING_PROV_NAME,--Added on 10/17
        ser2.PROV_TYPE AS AUTHORIZING_PROV_TYPE,--Added on 10/17
    ----Med-----------------------------------------------
        med.GROUPER_ID,--Added on 3/6
        med.GROUPER_NAME,--Added on 3/6
        om.MEDICATION_ID, -- Added on 1/30(b)
    --CASE 
    --	WHEN cm.NAME IS NULL 
    --		THEN om.DESCRIPTION
    --	ELSE cm.NAME
    --END 	AS MED_NAME,-- Removed on 1/30(b) -- wrong alias???
    --cm.NAME AS MED_NAME, -- Added on 1/30(b), removed on 3/6
        med.MED_NAME,--Added on 3/6
        rt.NAME AS MAR_ROUTE,--use the ROUTE from MAR_ADMIN_INFO, NOT CLARITY_MEDICATION, renamed it on 3/6!
        mar.TAKEN_TIME,
    --SUBSTR(mar.TAKEN_TIME,1,4)||SUBSTR(mar.TAKEN_TIME,6,2)||SUBSTR(mar.TAKEN_TIME,9,2)TAKEN_DATE_KEY,-- Added on 10/17
    --SUBSTR(mar.TAKEN_TIME,1,4)||SUBSTR(mar.TAKEN_TIME,6,2)||SUBSTR(mar.TAKEN_TIME,9,2) AS TAKEN_DATE_KEY,--Modified on 10/31
        --D3.DATEKEY AS TAKEN_DATE_KEY, -- Added on 11/6 to replace SUBSTR
        mr.NAME AS MAR_ACTION,
        CASE 
        WHEN rt.MED_ROUTE_C IN (11,54) -- MAR ROUTE!
            THEN 'INFUSION'
        ELSE 'INJECTION'
        END AS Treatment_Type,
    ----New added on 3/6
        CASE 
        WHEN med.GROUPER_ID=101822 
        THEN 'CHEMO MEDS'
        ELSE 'NON-CHEMO MEDS'
        END AS MED_TYPE,
    ----DX---------------------------------------------
        cc.code AS DX_CODE,
    --    cc.DX_NAME,
    --    cc.TUMOR_SITE,
    --    cc.CANCER_TYPE,
    --    cc.INTERDISCIPLINARY_TEAM,
        cc.Cancer_Stage,
    ----Treatment Plan---------------------------------------
        tpl.TREATMENT_PLAN_ID,
        tpl.TREATMENT_PLAN_NAME,-- Added on 1/30
        tpl.PROTOCOL_ID,-- Added on 1/30
        CPS.PROTOCOL_NAME,
    ----Demographics------------------------
        pat.BIRTH_DATE,
        -- EPIC_UTIL.EFN_DATEDIFF('ageyears',pat.BIRTH_DATE, hsp.CONTACT_DATE) AS Age,
        NULL AS AGE,
        sex.NAME AS SEX,
        adr.ADDRESS,
        pat.CITY,
        st.NAME AS STATE,
        loc.LOC_ID,
        loc.LOC_NAME,
        dep.DEPARTMENT_ID,
        dep.DEPARTMENT_NAME,
        dep.INPATIENT_DEPT_YN,-- Added on 3/14, Y=IP, N=OP
        sa.SERV_AREA_ID,
        sa.SERV_AREA_NAME,
        epm.PAYOR_ID,
        epm.PAYOR_NAME,
    ----Removed on 11/11/2021    adt.PAT_CLASS AS ADMIT_SOURCE ,
    ----Removed on 11/11/2021    adt.DEPARTMENT_NAME AS ADMIT_SOURCE_DEPT
    CAST(NULL AS VARCHAR2(254 BYTE)) AS ADMIT_SOURCE , -- Added on 11/11/2021
    CAST(NULL AS VARCHAR2(254 BYTE)) AS ADMIT_SOURCE_DEPT -- Added on 11/11/2021
    ------Additional columns for SP only----------------------
    --,CAST(NULL AS NUMBER(1)) AS PK -- Identity column
        , co.NAME AS COUNTY-- Added on 9/10/2019
    --    ,1 AS COUNT-- Added on 9/10/2019
    ------End of Additional columns for SP only----------------------
    --SELECT COUNT(1)
    ,TPL.CREATED_ON_TM
    ,om.ORDER_INST,
    cc.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE
    FROM ( 
        SELECT  DISTINCT
            pat.pat_mrn_id,
            om.ORDER_MED_ID,
            pat.PAT_NAME,
            dxm.LINE,
            icd10.DX_ID,
            icd10.CODE,
            om.LAST_MODIFIED_DATE,
            --cc.DESCRIPTION AS DX_NAME,
            --cc.TUMOR_SITE,
            --cc.CANCER_TYPE,
            --cc.INTERDISCIPLINARY_TEAM,
            row_number()
            OVER (PARTITION BY dxm.ORDER_MED_ID ORDER BY  dxm.ORDER_MED_ID ,dxm.LINE ASC) AS RowNbr
            ,stg.STAGE_GROUP_NAME AS Cancer_Stage
        FROM 
            {{ ref("helix_stg_daily_epic_stg_clarity_order_med") }} om
            LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_mar_admin_info") }} mar ON om.ORDER_MED_ID = mar.ORDER_MED_ID
            LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_patient") }}  pat ON pat.PAT_ID = om.PAT_ID
            LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_order_dx_med") }} dxm ON dxm.ORDER_MED_ID = mar.ORDER_MED_ID
            LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_edg_current_icd10") }} icd10 ON icd10.DX_ID = dxm.DX_ID AND icd10.LINE = 1 --Take first DX only
            JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_CANCER_CENTER_DIAGNOSIS") }} cc ON cc.ICD10_CODE = NVL(REGEXP_REPLACE(icd10.CODE, '[[:punct:]]'),'')--Added on 2/11/2019, Removed on 2/19
            LEFT JOIN (
            SELECT
                distinct icd10.CODE, pl.PAT_ID, stg.STAGE_GROUP_NAME
            FROM 
                {{ ref("helix_stg_daily_epic_stg_clarity_problem_list") }} pl
                LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_v_cancer_staging") }} stg ON stg.PROBLEM_LIST_ID = pl.PROBLEM_LIST_ID
                LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_edg_current_icd10") }} icd10 ON icd10.DX_ID = pl.DX_ID
            WHERE
                MOST_RECENT_CONTACT_YN ='Y'
                AND CLASSIFICATION_C =1
            ) stg ON stg.PAT_ID = pat.PAT_ID AND stg.code = icd10.CODE
        WHERE icd10.code NOT LIKE 'Z%'
            AND (mar.MAR_ACTION_C IN (1,6,102) OR mar.MAR_ACTION_C IS NULL)-- NULL to capture Meds admintered but not record in MAR
            AND om.ORDERING_DATE BETWEEN TO_DATE('2016-07-01','YYYY-MM-DD') AND TRUNC(CURRENT_TIMESTAMP(), 'DAY')   --Removed on 7/25/2019	
        ) cc 
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_order_med") }} om ON cc.ORDER_MED_ID = om.ORDER_MED_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_pat_enc") }} hsp ON om.PAT_ENC_CSN_ID = hsp.PAT_ENC_CSN_ID
    ------Cancer Infusion/Injection Medication List-------------------------
    JOIN 
    (
        SELECT 
            GCRL.BASE_GROUPER_ID AS GROUPER_ID, 
            GI.GROUPER_NAME,
            CM.MEDICATION_ID,
            CM.NAME AS MED_NAME,
            AR.NAME AS MED_ROUTE
        FROM {{ ref("helix_stg_daily_epic_stg_clarity_grouper_compiled_rec_list") }} GCRL
        JOIN {{ ref("helix_stg_daily_epic_stg_clarity_grouper_items") }} GI ON GCRL.BASE_GROUPER_ID=GI.GROUPER_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_medication") }} CM ON GCRL.GROUPER_RECORDS_NUMERIC_ID=CM.MEDICATION_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_rx_med_two") }} RMT ON RMT.MEDICATION_ID=CM.MEDICATION_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_admin_route") }} AR ON RMT.ADMIN_ROUTE_C=AR.MED_ROUTE_C 
        WHERE GCRL.BASE_GROUPER_ID IN ({{ var('fact_cancer_med_onc_treatment')['BaseGrouper'] }} )
    ---------------END OF Two new EPIC GROUPERs, totl 1482 MEDS----------------------------
    ) med ON med.MEDICATION_ID = om.MEDICATION_ID
    LEFT JOIN 
        ( SELECT     
            oe.ORDER_ID,
            max(oe.LINE) AS line
        FROM {{ ref("helix_stg_daily_epic_stg_clarity_order_last_edit") }} oe
        where oe.ORD_LST_ED_ACTION_C IN (4,5)
        GROUP BY oe.ORDER_ID
        ) le ON le.ORDER_ID = om.ORDER_MED_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_patient") }} pat ON pat.PAT_ID = om.PAT_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_coverage") }} cov ON cov.COVERAGE_ID = hsp.COVERAGE_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_epm") }} epm ON epm.PAYOR_ID = COV.PAYOR_ID -- Added on 2/4/2022
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_appt_status") }} aps ON aps.APPT_STATUS_C = hsp.APPT_STATUS_C
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_prc") }} prc ON prc.PRC_ID = hsp.APPT_PRC_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_disp_enc_type") }} ent ON ent.DISP_ENC_TYPE_C = hsp.ENC_TYPE_C
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_mar_admin_info") }} mar ON mar.ORDER_MED_ID = om.ORDER_MED_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_mar_rslt") }} mr ON mr.RESULT_C = mar.MAR_ACTION_C
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_pat_address") }} adr ON adr.PAT_ID = pat.PAT_ID AND adr.LINE = 1
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_state") }} st ON st.STATE_C = pat.STATE_C
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_sex") }} sex ON sex.RCPT_MEM_SEX_C = pat.SEX_C
    --------------
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_county") }} co ON co.COUNTY_C = pat.COUNTY_C--Added on 9/10/2019
    ---------------
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_ser") }} ser ON ser.PROV_ID = hsp.VISIT_PROV_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_ser") }} ser2 ON ser2.PROV_ID =om. AUTHRZING_PROV_ID-- Added on 10/17
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_order_dx_med") }} dxm ON dxm.ORDER_MED_ID = om.ORDER_MED_ID 
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_edg") }} edg ON edg.DX_ID = dxm.DX_ID 
    --------------------------
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_dep") }} dep ON dep.DEPARTMENT_ID = om.PAT_LOC_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_loc") }} loc ON loc.LOC_ID = dep.REV_LOC_ID
    -----------------------------------------
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_sa") }} sa ON sa.SERV_AREA_ID = loc.SERV_AREA_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_admin_route") }} rt ON rt.MED_ROUTE_C = mar.ROUTE_C -- this is the ROUTE from MAR_ADMIN_INFO, NOT CLARITY_MEDICATION!
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_order_medmixinfo") }} mi ON mi.ORDER_MED_ID = om.ORDER_MED_ID -- Mixed MED per ORDER_MED_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_medication") }} cm ON cm.MEDICATION_ID = mi.MEDICATION_ID -- MIXED MEDICATION_NAME
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_otp_info") }} oi ON oi.ORDER_ID = om.ORDER_MED_ID-- Added on 9/14
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_tpl_info") }} tpl ON tpl.TREATMENT_PLAN_ID = oi.OTP_TPL_ID
    JOIN  {{ ref("helix_stg_daily_epic_stg_clarity_cl_prl_ss") }} CPS ON tpl.PROTOCOL_ID=CPS.PROTOCOL_ID -- Added on 12/5
    ----------------------
    ----ADMIT SOURCE AND ADMIT SOURCE DEPT
    LEFT JOIN 
        ( SELECT 
            adt.PAT_ENC_CSN_ID,
        ----Removed on 11/11/2021  adt.DEPARTMENT_ID,
            ----Removed on 11/11/2021   dep.DEPARTMENT_NAME,
            adt.PAT_CLASS_C,
            pc.NAME AS PAT_CLASS
        FROM {{ ref("helix_stg_daily_epic_stg_clarity_adt") }} adt
        LEFT JOIN  {{ ref("helix_stg_daily_epic_stg_clarity_zc_pat_class") }} pc ON pc.ADT_PAT_CLASS_C = adt.PAT_CLASS_C
        LEFT JOIN  {{ ref("helix_stg_daily_epic_stg_clarity_dep") }} dep ON dep.DEPARTMENT_ID = adt.DEPARTMENT_ID
        WHERE  adt.EVENT_TYPE_C = 1
        ) adt ON adt.PAT_ENC_CSN_ID = hsp.PAT_ENC_CSN_ID
    ----End of ADMIT SOURCE AND ADMIT SOURCE DEPT
    --LEFT JOIN EDW.DIMDATE D ON hsp.CONTACT_DATE=D.ACTDATE-- Added on 11/6 to replace SUBSTR, Removed @EDWPROD on 9/19/2019
    --LEFT JOIN EDW.DIMDATE D2 ON om.ORDERING_DATE=D2.ACTDATE-- Added on 11/6 to replace SUBSTR, Removed @EDWPROD on 9/19/2019
    --LEFT JOIN EDW.DIMDATE D3 ON TRUNC(mar.TAKEN_TIME)=D3.ACTDATE-- Added on 11/6 to replace SUBSTR, Removed @EDWPROD on 9/19/2019
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_tpl_cycles") }} TPL_CYCLES on tpl.TREATMENT_PLAN_ID = TPL_CYCLES.TREATMENT_PLAN_ID AND TPL_CYCLES.CYCLE_NUM = 1
    WHERE  cc.RowNbr =1--pick only first DX if there are multiple ones
    AND (mar.MAR_ACTION_C IN ({{ var('fact_cancer_med_onc_treatment')['MarAction'] }}) OR mar.MAR_ACTION_C IS NULL)--Given,New Bag,Given by Other
    AND hsp.ENC_TYPE_C in ({{ var('fact_cancer_med_onc_treatment')['EncType'] }})--Infusion and hospital encounter -- Added encounter type "Office Visit" on 8/15/2019
    AND rt.MED_ROUTE_C IN ({{ var('fact_cancer_med_onc_treatment')['MedRoute'] }})--ROUTE FOR INFUSION/INJECTION
    AND le.ORDER_ID IS NULL
    AND SA.SERV_AREA_ID IN ({{ var('fact_cancer_med_onc_treatment')['ServiceArea'] }})-- exclude WHP---Added on 2/4/2022
    --------------------------------------------------------------------------
    UNION -- This is the union between MED ONC and ORAL CHEMO
    --------------------------------------------------------------------------

    SELECT distinct
        pat.PAT_MRN_ID,
        pat.PAT_NAME,
    ----Encounter------------------------------------
        om.PAT_ENC_CSN_ID,
        hsp.ENC_TYPE_C,
        ent.NAME AS Encounter_type,
        hsp.CONTACT_DATE,
    --SUBSTR(hsp.CONTACT_DATE,1,4)||SUBSTR(hsp.CONTACT_DATE,6,2)||SUBSTR(hsp.CONTACT_DATE,9,2)CONTACT_DATE_KEY,-- Added on 10/17
    --CAST ((SUBSTR(hsp.CONTACT_DATE,1,4)||SUBSTR(hsp.CONTACT_DATE,6,2)||SUBSTR(hsp.CONTACT_DATE,9,2))AS NUMBER(8) AS CONTACT_DATE_KEY,--Modified on 10/31
    --   D.DATEKEY AS CONTACT_DATE_KEY, -- Added on 11/6 to replace SUBSTR
    --om.ORDER_INST, -- removed on 1/30
        prc.PRC_ID AS VISIT_ID,-- Added alias on 11/6
        prc.PRC_NAME AS Visit_Type,
        aps.NAME AS Appt_status,
        ser.PROV_ID,
        ser.PROV_NAME,
        ser.PROV_TYPE,--Added on 10/17
    ----Med order-----------------------------------------------
        om.ORDERING_DATE, --Added on 10/17
    --SUBSTR(om.ORDERING_DATE,1,4)||SUBSTR(om.ORDERING_DATE,6,2)||SUBSTR(om.ORDERING_DATE,9,2)ORDERING_DATE_KEY,-- Added on 10/17
    --SUBSTR(om.ORDERING_DATE,1,4)||SUBSTR(om.ORDERING_DATE,6,2)||SUBSTR(om.ORDERING_DATE,9,2) AS ORDERING_DATE_KEY,--Modified on 10/31
    --    D2.DATEKEY AS ORDERING_DATE_KEY, -- Added on 11/6 to replace SUBSTR
        om.ORDER_MED_ID,
        om.DESCRIPTION AS Order_desc,
        ser2.PROV_ID AS AUTHORIZING_PROV_ID ,--Added on 10/17
        ser2.PROV_NAME AS AUTHORIZING_PROV_NAME,--Added on 10/17
        ser2.PROV_TYPE AS AUTHORIZING_PROV_TYPE,--Added on 10/17
    ----Med-----------------------------------------------
        med.GROUPER_ID,--Added on 3/6
        med.GROUPER_NAME,--Added on 3/6
        om.MEDICATION_ID, -- Added on 1/30(b)
    --CASE 
    --	WHEN cm.NAME IS NULL 
    --		THEN om.DESCRIPTION
    --	ELSE cm.NAME
    --END 	AS MED_NAME,-- Removed on 1/30(b) -- wrong alias???
    --cm.NAME AS MED_NAME, -- Added on 1/30(b), removed on 3/6
        med.MED_NAME,--Added on 3/6
    ----Removed for Oral Chemo on 10/11/2021----      rt.NAME AS MAR_ROUTE,--use the ROUTE from MAR_ADMIN_INFO, NOT CLARITY_MEDICATION, renamed it on 3/6!
    CAST(NULL AS VARCHAR2(254 BYTE))AS MAR_ROUTE, -- Added for Oral Chemo on 10/11/2021
    ----Removed for Oral Chemo on 10/11/2021----      mar.TAKEN_TIME,
    CAST(NULL AS DATE)  AS TAKEN_TIME, -- Added for Oral Chemo on 10/11/2021
    --SUBSTR(mar.TAKEN_TIME,1,4)||SUBSTR(mar.TAKEN_TIME,6,2)||SUBSTR(mar.TAKEN_TIME,9,2)TAKEN_DATE_KEY,-- Added on 10/17
    --SUBSTR(mar.TAKEN_TIME,1,4)||SUBSTR(mar.TAKEN_TIME,6,2)||SUBSTR(mar.TAKEN_TIME,9,2) AS TAKEN_DATE_KEY,--Modified on 10/31
    ----Removed for Oral Chemo on 10/11/2021----      D3.DATEKEY AS TAKEN_DATE_KEY, -- Added on 11/6 to replace SUBSTR
    -- CAST(NULL AS NUMBER(38,0))  AS TAKEN_DATE_KEY, -- Added for Oral Chemo on 10/11/2021
    ----Removed for Oral Chemo on 10/11/2021----      mr.NAME AS MAR_ACTION,
    CAST(NULL AS VARCHAR2(254 BYTE)) AS MAR_ACTION, -- Added for Oral Chemo on 10/11/2021
    ----Removed for Oral Chemo on 10/11/2021----      CASE 
    ----Removed for Oral Chemo on 10/11/2021----  	 WHEN rt.MED_ROUTE_C IN (11,54) -- MAR ROUTE!
    ----Removed for Oral Chemo on 10/11/2021----  		THEN 'INFUSION'
    ----Removed for Oral Chemo on 10/11/2021----  	ELSE 'INJECTION'
    ----Removed for Oral Chemo on 10/11/2021----  	END AS Treatment_Type,
    'ORALCHEMO' AS Treatment_Type,--Added for Oral Chemo on 10/11/2021
    ----New added on 3/6
    ----Removed for Oral Chemo on 10/11/2021----    CASE 
    ----Removed for Oral Chemo on 10/11/2021----	 WHEN med.GROUPER_ID=101822 
    ----Removed for Oral Chemo on 10/11/2021----     THEN 'CHEMO MEDS'
    ----Removed for Oral Chemo on 10/11/2021----	ELSE 'NON-CHEMO MEDS'
    ----Removed for Oral Chemo on 10/11/2021----	END AS MED_TYPE,
    'ORAL CHEMO' AS MED_TYPE,--Added for Oral Chemo on 10/11/2021
    ----DX---------------------------------------------
    cc.code AS DX_CODE,
    --
    -- cc.DX_NAME,
    --
    --  cc.TUMOR_SITE,
    -- cc.CANCER_TYPE,
    --cc.INTERDISCIPLINARY_TEAM,
    --
    cc.Cancer_Stage,
    ----Treatment Plan---------------------------------------
        tpl.TREATMENT_PLAN_ID,
        tpl.TREATMENT_PLAN_NAME,-- Added on 1/30
        tpl.PROTOCOL_ID,-- Added on 1/30
    CPS.PROTOCOL_NAME,

    ----Demographics------------------------
        pat.BIRTH_DATE,
        -- EPIC_UTIL.EFN_DATEDIFF('ageyears',pat.BIRTH_DATE, hsp.CONTACT_DATE) AS Age, todo to be updated
        NULL as Age,
        sex.NAME AS SEX,
        adr.ADDRESS,
        pat.CITY,
        st.NAME AS STATE,
        loc.LOC_ID,
        loc.LOC_NAME,
        dep.DEPARTMENT_ID,
        dep.DEPARTMENT_NAME,
        dep.INPATIENT_DEPT_YN,-- Added on 3/14, Y=IP, N=OP
        sa.SERV_AREA_ID,
        sa.SERV_AREA_NAME,
        epm.PAYOR_ID,
        epm.PAYOR_NAME,
    ----Removed on 11/11/2021    adt.PAT_CLASS AS ADMIT_SOURCE ,
    ----Removed on 11/11/2021    adt.DEPARTMENT_NAME AS ADMIT_SOURCE_DEPT
    CAST(NULL AS VARCHAR2(254 BYTE)) AS ADMIT_SOURCE , -- Added on 11/11/2021
    CAST(NULL AS VARCHAR2(254 BYTE)) AS ADMIT_SOURCE_DEPT -- Added on 11/11/2021
    ------Additional columns for SP only----------------------
    --,CAST(NULL AS NUMBER(1)) AS PK -- Identity column
        , co.NAME AS COUNTY-- Added on 9/10/2019
    --    ,1 AS COUNT-- Added on 9/10/2019
    ,TPL.CREATED_ON_TM
    ,om.ORDER_INST,
    cc.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE
    FROM 
    ( SELECT  DISTINCT
            pat.pat_mrn_id,
            om.ORDER_MED_ID,
            pat.PAT_NAME,
            dxm.LINE,
            icd10.DX_ID,
            icd10.CODE,
            om.LAST_MODIFIED_DATE,
    --        cc.DESCRIPTION AS DX_NAME,
    --        cc.TUMOR_SITE,
    --        cc.CANCER_TYPE,
    --        cc.INTERDISCIPLINARY_TEAM,
        row_number()
            OVER (PARTITION BY dxm.ORDER_MED_ID ORDER BY  dxm.ORDER_MED_ID ,dxm.LINE ASC) AS RowNbr
            ,stg.STAGE_GROUP_NAME AS Cancer_Stage
            FROM {{ ref("helix_stg_daily_epic_stg_clarity_order_med") }} om
            LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_patient") }} pat ON pat.PAT_ID = om.PAT_ID
            LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_order_dx_med") }} dxm ON dxm.ORDER_MED_ID = om.ORDER_MED_ID -- Modified to "LEFT JOIN" on 10/11/2021
            LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_edg_current_icd10") }} icd10 ON icd10.DX_ID = dxm.DX_ID
            AND icd10.LINE = 1 --Take first DX only
    --     JOIN CLRMMCUST.MMC_CANCER_CENTER_ICD10 cc ON cc.ICD10_CODE = NVL(REGEXP_REPLACE(icd10.CODE, '[[:punct:]]'),'')-- Removed on 2/11/2019, changed it back on 2/19
        JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_CANCER_CENTER_DIAGNOSIS") }} cc ON cc.ICD10_CODE = NVL(REGEXP_REPLACE(icd10.CODE, '[[:punct:]]'),'')--Added on 2/11/2019, Removed on 2/19

            LEFT JOIN 
                ( SELECT distinct icd10.CODE, pl.PAT_ID, stg.STAGE_GROUP_NAME
                FROM {{ ref("helix_stg_daily_epic_stg_clarity_problem_list") }}  pl
                LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_v_cancer_staging") }} stg ON stg.PROBLEM_LIST_ID = pl.PROBLEM_LIST_ID
                LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_edg_current_icd10") }} icd10 ON icd10.DX_ID = pl.DX_ID
                WHERE  MOST_RECENT_CONTACT_YN ='Y'
                    AND CLASSIFICATION_C =1
                ) stg ON stg.PAT_ID = pat.PAT_ID AND stg.code = icd10.CODE

            WHERE icd10.code NOT LIKE 'Z%'
            ----Removed for Oral Chemo on 10/11/2021----      AND (mar.MAR_ACTION_C IN (1,6,102) OR mar.MAR_ACTION_C IS NULL)-- NULL to capture Meds admintered but not record in MAR
            --	AND om.ORDERING_DATE BETWEEN '01-Jun-2018' AND '30-june-2018'
            ----Removed for Oral Chemo on 10/11/2021----       AND om.ORDERING_DATE BETWEEN TO_DATE('2016-07-01','YYYY-MM-DD')  AND TRUNC(SYSDATE)  --Removed on 7/25/2019	
            ) cc 
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_order_med") }} om ON cc.ORDER_MED_ID = om.ORDER_MED_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_pat_enc") }} hsp ON om.PAT_ENC_CSN_ID = hsp.PAT_ENC_CSN_ID 
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_coverage") }} COV ON hsp.COVERAGE_ID=COV.COVERAGE_ID--Added on  8/24/2020 
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_epp") }} EPP--Added on  8/24/2020
    ON COV.PLAN_ID=EPP.BENEFIT_PLAN_ID--Added on  8/24/2020

    ------Cancer Infusion/Injection Medication List-------------------------
    JOIN 
    (
    ---------------Use Two new EPIC GROUPERs instead, totl 1482 MEDS----------------------------
        SELECT 
            GCRL.BASE_GROUPER_ID AS GROUPER_ID, 
            GI.GROUPER_NAME,
            CM.MEDICATION_ID,
            CM.NAME AS MED_NAME,
    --MED.FORM AS MED_FORM,
            AR.NAME AS MED_ROUTE
    --,
    --GCRL.*
    --SELECT GCRL.BASE_GROUPER_ID,COUNT(1)
        FROM {{ ref("helix_stg_daily_epic_stg_clarity_grouper_compiled_rec_list") }} GCRL
        JOIN {{ ref("helix_stg_daily_epic_stg_clarity_grouper_items") }} GI ON GCRL.BASE_GROUPER_ID=GI.GROUPER_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_medication") }} CM ON GCRL.GROUPER_RECORDS_NUMERIC_ID=CM.MEDICATION_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_rx_med_two") }} RMT ON RMT.MEDICATION_ID=CM.MEDICATION_ID
        LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_admin_route") }} AR ON RMT.ADMIN_ROUTE_C=AR.MED_ROUTE_C 
    ----Removed for Oral Chemo on 10/11/2021----     WHERE GCRL.BASE_GROUPER_ID IN (101822,408101822)
    WHERE GCRL.BASE_GROUPER_ID IN ({{ var('fact_cancer_med_onc_treatment')['OralChemo'] }} )  ----Added for Oral Chemo on 10/11/2021     
    ---------------END OF Two new EPIC GROUPERs, totl 1482 MEDS----------------------------
    ) med ON med.MEDICATION_ID = om.MEDICATION_ID

    ------End of Cancer Infusion/Injection Medication List-------------------------------

    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_patient") }}  pat ON pat.PAT_ID = om.PAT_ID  
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_epm") }} epm ON epm.PAYOR_ID = COV.PAYOR_ID -- Changed 2/4/2022
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_appt_status") }}  aps ON aps.APPT_STATUS_C = hsp.APPT_STATUS_C
    LEFT JOIN  {{ ref("helix_stg_daily_epic_stg_clarity_prc") }}  prc ON prc.PRC_ID = hsp.APPT_PRC_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_disp_enc_type") }} ent ON ent.DISP_ENC_TYPE_C = hsp.ENC_TYPE_C 
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_pat_address") }}  adr ON adr.PAT_ID = pat.PAT_ID AND adr.LINE = 1 
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_state") }}  st ON st.STATE_C = pat.STATE_C
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_sex") }}  sex ON sex.RCPT_MEM_SEX_C = pat.SEX_C 
    --------------
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_county") }} co ON co.COUNTY_C = pat.COUNTY_C--Added on 9/10/2019
    ---------------
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_ser") }} ser ON ser.PROV_ID = hsp.VISIT_PROV_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_ser") }} ser2 ON ser2.PROV_ID =om. AUTHRZING_PROV_ID-- Added on 10/17
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_order_dx_med") }} dxm ON dxm.ORDER_MED_ID = om.ORDER_MED_ID 
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_edg") }} edg ON edg.DX_ID = dxm.DX_ID 
    --------------------------
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_dep") }} dep ON dep.DEPARTMENT_ID = om.PAT_LOC_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_loc") }} loc ON loc.LOC_ID = dep.REV_LOC_ID
    -----------------------------------------
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_sa") }} sa ON sa.SERV_AREA_ID = loc.SERV_AREA_ID
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_medication") }} cm ON cm.MEDICATION_ID = om.MEDICATION_ID --  Added for Oral Chemo on 10/11/2021
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_otp_info") }} oi ON oi.ORDER_ID = om.ORDER_MED_ID-- Added on 9/14
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_tpl_info") }} tpl ON tpl.TREATMENT_PLAN_ID = oi.OTP_TPL_ID

    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_cl_prl_ss") }} CPS ON tpl.PROTOCOL_ID=CPS.PROTOCOL_ID -- Added LEFT JOIN on 10/20/2021
    ----ADMIT SOURCE AND ADMIT SOURCE DEPT
    LEFT JOIN (
        SELECT 
            adt.PAT_ENC_CSN_ID,
            ----Removed on 11/11/2021  adt.DEPARTMENT_ID,
            ----Removed on 11/11/2021   dep.DEPARTMENT_NAME,
            adt.PAT_CLASS_C,
            pc.NAME AS PAT_CLASS
        FROM 
            {{ ref("helix_stg_daily_epic_stg_clarity_adt") }}  adt

            LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_pat_class") }} pc 
            ON pc.ADT_PAT_CLASS_C = adt.PAT_CLASS_C

            LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_dep") }} dep 
            ON dep.DEPARTMENT_ID = adt.DEPARTMENT_ID
        WHERE  adt.EVENT_TYPE_C = 1
        ) adt ON adt.PAT_ENC_CSN_ID = hsp.PAT_ENC_CSN_ID
    ----End of ADMIT SOURCE AND ADMIT SOURCE DEPT
    --LEFT JOIN EDW.DIMDATE D ON hsp.CONTACT_DATE=D.ACTDATE-- Added on 11/6 to replace SUBSTR, Removed @EDWPROD on 9/19/2019
    --LEFT JOIN EDW.DIMDATE D2 ON om.ORDERING_DATE=D2.ACTDATE-- Added on 11/6 to replace SUBSTR, Removed @EDWPROD on 9/19/2019
    ----Removed for Oral Chemo on 10/11/2021----LEFT JOIN EDW.DIMDATE D3 ON TRUNC(mar.TAKEN_TIME)=D3.ACTDATE-- Added on 11/6 to replace SUBSTR, Removed @EDWPROD on 9/19/2019
    LEFT JOIN {{ ref("helix_stg_daily_epic_stg_clarity_tpl_cycles") }} TPL_CYCLES on tpl.TREATMENT_PLAN_ID = TPL_CYCLES.TREATMENT_PLAN_ID AND TPL_CYCLES.CYCLE_NUM = 1
    WHERE  
    cc.RowNbr =1--pick only first DX if there are multiple ones
    AND SA.SERV_AREA_ID IN ({{ var('fact_cancer_med_onc_treatment')['ServiceArea'] }})-- exclude WHP---Added on 2/4/2022
    AND om.ORDER_STATUS_C NOT IN ({{ var('fact_cancer_med_onc_treatment')['OrderStatus'] }} ) -- Added on 11/11/2021 to exclude canceled and discontinued ORAL CHEMO orders
    ORDER BY 1, 6,14,26)
)
        
SELECT 
    CTE.PAT_MRN_ID AS PAT_MRN_ID,
    CTE.PAT_NAME AS PAT_NAME,
    CTE.PAT_ENC_CSN_ID AS PAT_ENC_CSN_ID,
    CTE.ENC_TYPE_C AS ENC_TYPE_C,
    CTE.Encounter_type AS ENCOUNTER_TYPE,
    CTE.CONTACT_DATE AS CONTACT_DATE,
    NULL AS CONTACT_DATE_KEY,
    CTE.VISIT_ID AS VISIT_ID,
    CTE.Visit_Type AS VISIT_TYPE,
    CTE.Appt_status AS APPT_STATUS,
    CTE.PROV_ID AS PROV_ID,
    CTE.PROV_NAME AS PROV_NAME,
    CTE.PROV_TYPE AS PROV_TYPE,
    CTE.ORDERING_DATE AS ORDERING_DATE,
    NULL AS ORDERING_DATE_KEY,
    CTE.ORDER_MED_ID AS ORDER_MED_ID,
    CTE.Order_desc AS ORDER_DESC,
    CTE.AUTHORIZING_PROV_ID AS AUTHORIZING_PROV_ID,
    CTE.AUTHORIZING_PROV_NAME AS AUTHORIZING_PROV_NAME,
    CTE.AUTHORIZING_PROV_TYPE AS AUTHORIZING_PROV_TYPE,
    CTE.GROUPER_ID AS GROUPER_ID,
    CTE.GROUPER_NAME AS GROUPER_NAME,
    CTE.MEDICATION_ID AS MEDICATION_ID,
    CTE.MED_NAME AS MED_NAME,
    CTE.MAR_ROUTE AS MAR_ROUTE,
    
    NULL AS TAKEN_DATE_KEY,
    CTE.MAR_ACTION AS MAR_ACTION,
    CTE.Treatment_Type AS TREATMENT_TYPE,
    CTE.MED_TYPE AS MED_TYPE,
    CTE.DX_CODE AS DX_CODE,
    NULL AS DX_NAME,
    NULL AS TUMOR_SITE,
    NULL AS CANCER_TYPE,
    NULL AS INTERDISCIPLINARY_TEAM,
    CTE.CANCER_STAGE AS CANCER_STAGE,
    CTE.TREATMENT_PLAN_ID AS TREATMENT_PLAN_ID,
    CTE.TREATMENT_PLAN_NAME AS TREATMENT_PLAN_NAME,
    CTE.PROTOCOL_ID AS PROTOCOL_ID,
    CTE.PROTOCOL_NAME AS PROTOCOL_NAME,
    CTE.BIRTH_DATE AS BIRTH_DATE,
    CTE.AGE AS AGE,
    CTE.SEX AS SEX,
    CTE.ADDRESS AS ADDRESS,
    CTE.CITY AS CITY,
    CTE.STATE AS STATE,
    CTE.LOC_ID AS LOC_ID,
    CTE.LOC_NAME AS LOC_NAME,
    CTE.DEPARTMENT_ID AS DEPARTMENT_ID,
    CTE.DEPARTMENT_NAME AS DEPARTMENT_NAME,
    CTE.INPATIENT_DEPT_YN AS INPATIENT_DEPT_YN,
    CTE.SERV_AREA_ID AS SERV_AREA_ID,
    CTE.SERV_AREA_NAME AS SERV_AREA_NAME,
    CTE.PAYOR_ID AS PAYOR_ID,
    CTE.PAYOR_NAME AS PAYOR_NAME,
    NULL AS ADMIT_SOURCE,
    NULL AS ADMIT_SOURCE_DEPT,
    CTE.COUNTY AS COUNTY,
    NULL AS SOURCE_SYSTEM,
    NULL AS EDW_CREATE_JOB_ID,
    NULL AS EDW_CREATE_DTTM,
    NULL AS ETL_PROCESS,
    CTE.CREATED_ON_TM AS TREATMENT_SIGNED_DATETIME,
    -- CTE.ORDER_DATETIME AS ORDER_DATETIME,
    -- CTE.nan AS TAKEN_TIME,
     NULL as TAKEN_TIME,
     NULL AS ORDER_DATETIME,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE
    

{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_CANCER_MED_ONC_TREATMENT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        