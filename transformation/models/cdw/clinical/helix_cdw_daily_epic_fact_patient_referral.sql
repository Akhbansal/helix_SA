
--Model to load incremental data from FACT_PATIENT_REFERRAL

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_PATIENT_REFERRAL',
    unique_key='NATIVE_PROCEDURE_ORDER_EPIC_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_FIN_REFERRAL'),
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

WITH PROV AS (
	SELECT PROVIDER_ID, max(MODIFIED_TIMESTAMP), TRIM (NATIVE_PROVIDER_ID) AS NATIVEPROVIDERID
	FROM {{ source("helix_analytics_de_proj_cdw", "DIM_EPIC_PROVIDERS") }} 
	GROUP BY PROVIDER_ID, NATIVE_PROVIDER_ID
	HAVING COUNT(PROVIDER_ID)>=1
),

-- ORDERS-- part 1 
orders as(
	SELECT distinct
		a.NATIVE_NON_MED_ORDER_ID AS procedure_order_epic_id,
		a.ORDER_TYPE_ID AS typeID,
		b.NON_MED_ORDER_TYPE_DESCRIPTION AS type_desc,
		a.NATIVE_NON_MED_ORDER_CLASS_ID AS class_id,
		j.NON_MED_ORDER_CLASS_DESCRIPTION AS class_desc,
		c.NATIVE_MRN as NATIVEMRN,
		concat(c.NATIVE_MRN, h.NATIVE_PROCEDURE_ID) AS MRN_ORDER_ID,
		lpd.PROVIDER_DESCRIPTION AS ordering_provider,
		lpe.PROVIDER_DESCRIPTION AS authorizing_provider,
		ORDER_CREATE_DATETIME AS order_date,

		CASE WHEN k.NATIVE_OP_VISIT_ID IS NOT NULL THEN k.NATIVE_OP_VISIT_ID
			WHEN l.NATIVE_ER_VISIT_ID IS NOT NULL THEN l.NATIVE_ER_VISIT_ID
			ELSE 'null'
		END AS encounter_csn_id,
		g.NATIVE_DEPARTMENT_ID,
		g.DEPARTMENT_CODE AS ordering_epic_dept,
		m.CLINICAL_DEPT_GROUPER_LEVEL_1 AS ordering_ctb_1,
		h.PROCEDURE_NAME AS ORDER_name,
		h.NATIVE_PROCEDURE_ID AS order_name_id,
		i.Target_CTB_1,
		i.Target_CTB_1_Spec,
		i.Target_Mapping_Order,
		i.Service_Area AS lookup_sa,
		i.CTB_1 AS Lookup_CTB1,
		i.CTB_1_Spec AS Lookup_CTB1_Spec,
		a.NATIVE_NON_MED_ORDER_STATUS_ID AS status
	FROM {{ source("helix_analytics_de_proj_cdw", "FACT_NON_MEDICATION_ORDER") }}   a
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_NON_MED_ORDER_TYPE") }}  b ON b.NATIVE_NON_MED_ORDER_TYPE_ID = a.ORDER_TYPE_ID AND b.DATA_SOURCE_NAME = {{ var('fact_patient_referral')['Source_system'] }}
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PATIENT") }}  c ON a.PATIENT_ID = c.PATIENT_ID_SK
		LEFT JOIN prov d ON d.NATIVEPROVIDERID = trim(a.NATIVE_ORDER_PROVIDER_ID)
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PROVIDER") }} lpd  on lpd.PROVIDER_ID_SK = d.PROVIDER_ID
		LEFT JOIN prov e on e.NATIVEPROVIDERID = trim(a.NATIVE_PROVIDER_ID)
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PROVIDER") }} lpe ON lpe.PROVIDER_ID_SK = e.PROVIDER_ID
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DEPARTMENT") }}  g ON g.NATIVE_DEPARTMENT_ID = a.NATIVE_DEPARTMENT_ID 
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_FACILITY_CAREUNIT") }}  fcru ON fcru.NATIVE_DEPARTMENT_ID = a.NATIVE_DEPARTMENT_ID  AND fcru.IS_DEPARTMENT_YN = {{ var('fact_patient_referral')['IS_DEPARTMENT_YN'] }}
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PROCEDURE") }}   h ON h.NATIVE_PROCEDURE_ID = a.NATIVE_NON_MED_ORDER_TYPE_ID
		LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_cdw_referral_mapping') }} i ON i.ID = h.NATIVE_PROCEDURE_ID
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_NON_MED_ORDER_CLASS") }} j ON j.NATIVE_NON_MED_ORDER_CLASS_ID = a.NATIVE_NON_MED_ORDER_CLASS_ID
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "FACT_OUTPATIENT_ENCOUNTER") }} k ON k.OP_VISIT_ID = a.OP_VISIT_ID
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "FACT_ER_ENCOUNTER") }} l ON l.NATIVE_ER_VISIT_ID = a.ER_VISIT_ID
		LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_cdw_fin_department_grouper_custom') }} m ON m.DEPARTMENT_ID = g.NATIVE_DEPARTMENT_ID 
	WHERE b.NON_MED_ORDER_TYPE_DESCRIPTION = {{ var('fact_patient_referral')['NONMEDORDERTYPEDESC'] }} 
		AND a.NATIVE_NON_MED_ORDER_STATUS_ID <>{{ var('fact_patient_referral')['Canceled'] }} 
		AND fcru.NATIVE_SERVICE_AREA_ID ={{ var('fact_patient_referral')['NATIVE_SERVICE_AREA_ID'] }} 
		AND h.NATIVE_PROCEDURE_ID in ({{ var('fact_patient_referral')['NATIVEPROCEDURECODEID'] }}, {{ var('fact_patient_referral')['NATIVEPROCEDURECODEID1'] }})
		AND a.DATA_SOURCE_NAME={{ var('fact_patient_referral')['Source_system'] }}
		AND ORDER_CREATE_DATETIME between {{ var('fact_patient_referral')['ORDER_START_DT'] }} and {{ var('fact_patient_referral')['ORDER_END_DT'] }}
	ORDER BY c.NATIVE_MRN, h.PROCEDURE_NAME, a.ORDER_CREATE_DATETIME 
),





---------------------- visit query for min appt made dt for CTB 1 matches in SA 10---

 --- Part 2 --  changes made
mapped_visits AS (
 


SELECT 
	a.MRN,
	d.procedure_order_epic_id,
	d.ORDER_NAME,
	d.order_date,
	d.TARGET_CTB_1    ,
	d.TARGET_CTB_1_SPEC,
	a.NATIVE_APPOINTMENT_ID AS encounter_csn,
	TRUNC(a.APPOINTMENT_CREATED_DATE,'DAY') as Min_Appt_Made_Dt_final,
	TRUNC(a.APPOINTMENT_DATETIME,'DAY') as Min_Appt_Dt,
    a.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE

FROM {{ source("helix_analytics_de_proj_cdw", "FACT_APPOINTMENT") }}  a
	LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DEPARTMENT") }} b ON b.NATIVE_DEPARTMENT_ID = a.NATIVE_DEPT_ID 
    LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_FACILITY_CAREUNIT") }}  fcru ON fcru.NATIVE_DEPARTMENT_ID = b.NATIVE_DEPARTMENT_ID  AND fcru.IS_DEPARTMENT_YN = {{ var('fact_patient_referral')['IS_DEPARTMENT_YN'] }}
	LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_cdw_fin_department_grouper_custom') }} c ON c.DEPARTMENT_ID = b.NATIVE_DEPARTMENT_ID 
	RIGHT JOIN orders d ON d.NATIVEMRN = a.MRN AND upper(c.CLINICAL_DEPT_GROUPER_LEVEL_1) = upper(d.Lookup_CTB1) and  TRUNC(a.APPOINTMENT_DATETIME,'DAY') >= d.order_date AND d.lookup_sa = fcru.NATIVE_SERVICE_AREA_ID 
WHERE 
	fcru.NATIVE_SERVICE_AREA_ID = {{ var('fact_patient_referral')['NATIVE_SERVICE_AREA_ID'] }} 
	AND a.APPOINTMENT_STATUS_ID IN {{ var('fact_patient_referral')['APPTSTATUSID'] }}
	AND TRUNC(a.APPOINTMENT_DATETIME,'DAY') >= d.order_date
	AND TRUNC(a.APPOINTMENT_CREATED_DATE,'DAY') <=  {{ var('fact_patient_referral')['CREATE_END_DT'] }}
	AND d.Lookup_CTB1_Spec IS NULL
	AND a.DATA_SOURCE_NAME = {{ var('fact_patient_referral')['Source_system'] }}


UNION -- first union
---------------- visit query for min appt made dt for CTB 1 Spec matchesin SA 10---- 

SELECT 
	a.MRN,
	d.procedure_order_epic_id,
	d.ORDER_NAME,
	d.order_date,
	d.TARGET_CTB_1    ,
	d.TARGET_CTB_1_SPEC,
	a.NATIVE_APPOINTMENT_ID AS encounter_csn,
	TRUNC(a.APPOINTMENT_CREATED_DATE,'DAY') as Min_Appt_Made_Dt_final,
	TRUNC(a.APPOINTMENT_DATETIME,'DAY') as Min_Appt_Dt,
    a.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE
FROM {{ source("helix_analytics_de_proj_cdw", "FACT_APPOINTMENT") }} a
	LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DEPARTMENT") }} b ON b.NATIVE_DEPARTMENT_ID = a.NATIVE_DEPT_ID 
    LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_FACILITY_CAREUNIT") }}  fcru ON fcru.NATIVE_DEPARTMENT_ID = b.NATIVE_DEPARTMENT_ID  AND fcru.IS_DEPARTMENT_YN = {{ var('fact_patient_referral')['IS_DEPARTMENT_YN'] }}
	LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_cdw_fin_department_grouper_custom') }} c ON c.DEPARTMENT_ID = b.NATIVE_DEPARTMENT_ID 
	RIGHT JOIN orders d ON d.NATIVEMRN = a.MRN AND upper(c.CLINICAL_DEPT_GROUPER_LEVEL_1) = upper(d.Lookup_CTB1) and upper(b.DEPARTMENT_SPECIALTY) = upper(d.Lookup_CTB1_Spec) and  TRUNC(a.APPOINTMENT_DATETIME,'DAY') >= d.order_date AND d.lookup_sa = fcru.NATIVE_SERVICE_AREA_ID 
WHERE 
	fcru.NATIVE_SERVICE_AREA_ID = {{ var('fact_patient_referral')['NATIVE_SERVICE_AREA_ID'] }}
	AND a.APPOINTMENT_STATUS_ID IN  {{ var('fact_patient_referral')['APPTSTATUSID'] }}
	AND TRUNC(a.APPOINTMENT_DATETIME,'DAY') >= d.order_date
	AND TRUNC(a.APPOINTMENT_CREATED_DATE,'DAY') <=  {{ var('fact_patient_referral')['CREATE_END_DT'] }}
	AND d.Lookup_CTB1_Spec IS NOT null
	AND a.DATA_SOURCE_NAME = {{ var('fact_patient_referral')['Source_system'] }}

UNION -- 2nd union
-------------------------- visit query for min appt made dt for CTB 1 Spec matches outside of SA 10

SELECT 
	a.MRN,
	d.procedure_order_epic_id,
	d.ORDER_NAME,
	d.order_date,
	d.TARGET_CTB_1    ,
	d.TARGET_CTB_1_SPEC,
	a.NATIVE_APPOINTMENT_ID AS encounter_csn,
	TRUNC(a.APPOINTMENT_CREATED_DATE,'DAY') as Min_Appt_Made_Dt_final,
	TRUNC(a.APPOINTMENT_DATETIME,'DAY') as Min_Appt_Dt,
    a.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE
FROM {{ source("helix_analytics_de_proj_cdw", "FACT_APPOINTMENT") }} a
	LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DEPARTMENT") }}  b ON b.NATIVE_DEPARTMENT_ID = a.NATIVE_DEPT_ID 
    LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_FACILITY_CAREUNIT") }}  fcru ON fcru.NATIVE_DEPARTMENT_ID = b.NATIVE_DEPARTMENT_ID  AND fcru.IS_DEPARTMENT_YN = {{ var('fact_patient_referral')['IS_DEPARTMENT_YN'] }}
	LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_cdw_fin_department_grouper_custom') }} c ON c.DEPARTMENT_ID = b.NATIVE_DEPARTMENT_ID 
	RIGHT JOIN orders d ON d.NATIVEMRN = a.MRN AND upper(b.DEPARTMENT_SPECIALTY) = upper(d.Lookup_CTB1_Spec) and  TRUNC(a.APPOINTMENT_DATETIME,'DAY') >= d.order_date AND d.lookup_sa = fcru.NATIVE_SERVICE_AREA_ID 
WHERE 
	fcru.NATIVE_SERVICE_AREA_ID <> {{ var('fact_patient_referral')['NATIVE_SERVICE_AREA_ID'] }} 
	AND a.APPOINTMENT_STATUS_ID IN {{ var('fact_patient_referral')['APPTSTATUSID'] }}
	AND TRUNC(a.APPOINTMENT_DATETIME,'DAY') >= d.order_date 
	AND TRUNC(a.APPOINTMENT_CREATED_DATE,'DAY') <= {{ var('fact_patient_referral')['CREATE_END_DT'] }}
	AND d.Lookup_CTB1_Spec IS not NULL
	AND a.DATA_SOURCE_NAME = {{ var('fact_patient_referral')['Source_system'] }}
),

-- Part 3 -- multiple changes were made
mapped_visits_combined AS (
	SELECT DISTINCT
		a.NATIVEMRN,
		a.ORDER_name,
		a.order_name_id,
		a.procedure_order_epic_id,
		a.order_date,
		a.ordering_ctb_1,
		a.Target_CTB_1,
		a.Target_CTB_1_Spec,
		b.Min_Appt_Made_Dt_final,
		b.Min_Appt_Dt,
		c.REFERRALEPICID,
		d.NATIVEPROVIDERID AS ref_to_prov_ID,
		lpe.PROVIDER_DESCRIPTION AS ref_to_prov,
		-- lpe.PRIMARY_SPECIALTY_DESC AS ref_to_prov_prim_spec,
        null AS ref_to_prov_prim_spec,--todo to be removed adn uncomment above line
		c.REFERREDTOPROVIDERSPECIALTY AS Referred_to_Prov_Spec,
		c.REFERREDTOSPECIALTY AS Referred_to_Spec,
		e.DEPARTMENT_CODE as Referred_to_Dept,
		e.NATIVE_DEPARTMENT_ID AS Referred_to_Dept_id,
		e.DEPARTMENT_SPECIALTY as referred_to_dept_Spec,
		fcru.SERVICE_AREA_NAME as referred_to_dept_SA,
        b.LAST_MODIFIED_DATE,
		ROW_NUMBER () OVER (PARTITION BY a.procedure_order_epic_id ORDER BY b.min_appt_made_dt_final,b.Min_Appt_Dt)  as ags_order
	 FROM orders a
		LEFT JOIN mapped_visits b on a.procedure_order_epic_id = b.procedure_order_epic_id
		LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_fin_referral') }} c ON c.NATIVE_PROCEDUREORDERID = a.procedure_order_epic_id
		LEFT JOIN prov d ON trim(c.NATIVE_REFERREDTOPROVIDERID) = d.NATIVEPROVIDERID
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PROVIDER") }} lpe ON lpe.PROVIDER_ID_SK = d.PROVIDER_ID
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DEPARTMENT") }} e ON e.NATIVE_DEPARTMENT_ID = CAST(c.REFERREDTODEPARTMENTKEY as varchar)
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_FACILITY_CAREUNIT") }}  fcru ON fcru.NATIVE_DEPARTMENT_ID = e.NATIVE_DEPARTMENT_ID  AND fcru.IS_DEPARTMENT_YN = {{ var('fact_patient_referral')['IS_DEPARTMENT_YN'] }}
),
------------------ linked visits query for referrals linked to a visit--

-- part 4 -- changes were made
Linked_visits AS (
	SELECT DISTINCT
		c.NATIVE_MRN,
		h.PROCEDURE_NAME AS Order_name,
		h.NATIVE_PROCEDURE_ID AS order_name_id,
		a.NATIVE_NON_MED_ORDER_ID AS procedure_order_epic_id,
		TRUNC(a.ORDER_CREATE_DATETIME,'DAY') AS order_date,
		m.CLINICAL_DEPT_GROUPER_LEVEL_1 AS ordering_ctb_1,
		i.Target_CTB_1,
		i.Target_CTB_1_Spec,
		o.NATIVE_APPOINTMENT_ID AS visit_csn,
		TRUNC(o.APPOINTMENT_CREATED_DATE,'DAY') AS Min_Appt_Made_Dt_final,
		TRUNC(o.APPOINTMENT_DATETIME,'DAY') AS Min_Appt_Dt,
		o.APPOINTMENT_STATUS_ID,
		ROW_NUMBER () OVER (PARTITION BY a.NATIVE_NON_MED_ORDER_ID ORDER BY TRUNC(o.APPOINTMENT_CREATED_DATE,'DAY'),TRUNC(o.APPOINTMENT_DATETIME,'DAY') )  as ags_order_linked
	FROM {{ source("helix_analytics_de_proj_cdw", "FACT_NON_MEDICATION_ORDER") }}  a
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_NON_MED_ORDER_TYPE") }}  b on b.NATIVE_NON_MED_ORDER_TYPE_ID = a.ORDER_TYPE_ID AND b.DATA_SOURCE_NAME = {{ var('fact_patient_referral')['Source_system'] }}
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PATIENT") }}  c ON a.PATIENT_ID = c.PATIENT_ID_SK
		LEFT JOIN prov d ON d.NATIVEPROVIDERID = trim(a.NATIVE_ORDER_PROVIDER_ID)
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PROVIDER") }}  lpd ON lpd.PROVIDER_ID_SK = d.PROVIDER_ID
		LEFT JOIN prov e ON e.NATIVEPROVIDERID = trim(a.NATIVE_PROVIDER_ID)
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PROVIDER") }} lpe ON lpe.PROVIDER_ID_SK = e.PROVIDER_ID
		left JOIN {{ ref('helix_stg_daily_epic_stg_clarity_fin_referral') }} f ON f.NATIVE_PROCEDUREORDERID = a.NATIVE_NON_MED_ORDER_ID
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DEPARTMENT") }}  g ON g.NATIVE_DEPARTMENT_ID = a.NATIVE_DEPARTMENT_ID 
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_FACILITY_CAREUNIT") }}  fcru ON fcru.NATIVE_DEPARTMENT_ID = a.NATIVE_DEPARTMENT_ID  AND fcru.IS_DEPARTMENT_YN = {{ var('fact_patient_referral')['IS_DEPARTMENT_YN'] }}
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PROCEDURE") }} h ON h.NATIVE_PROCEDURE_ID = a.NATIVE_NON_MED_ORDER_TYPE_ID
		LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_cdw_referral_mapping') }} i ON i.ID = h.NATIVE_PROCEDURE_ID
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_NON_MED_ORDER_CLASS") }} j ON j.NATIVE_NON_MED_ORDER_CLASS_ID = a.NATIVE_NON_MED_ORDER_CLASS_ID AND j.DATA_SOURCE_NAME = {{ var('fact_patient_referral')['Source_system'] }}
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "FACT_OUTPATIENT_ENCOUNTER") }}  k ON k.OP_VISIT_ID = a.OP_VISIT_ID
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "FACT_ER_ENCOUNTER") }} l ON l.ER_VISIT_ID_SK = a.ER_VISIT_ID
		LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_cdw_fin_department_grouper_custom') }} m ON m.DEPARTMENT_ID = g.NATIVE_DEPARTMENT_ID 
		LEFT JOIN  {{ source("helix_analytics_de_proj_stg", "STG_CLARITY_PAT_ENC") }} enc ON enc.REFERRAL_ID = f.REFERRALEPICID
		left JOIN {{ source("helix_analytics_de_proj_cdw", "FACT_APPOINTMENT") }} o ON enc.PAT_ENC_CSN_ID = o.NATIVE_APPOINTMENT_ID
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DEPARTMENT") }} p ON p.NATIVE_DEPARTMENT_ID = CAST(f.REFERREDTODEPARTMENTKEY as varchar)
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_FACILITY_CAREUNIT") }}  fcru2 ON fcru2.NATIVE_DEPARTMENT_ID = p.NATIVE_DEPARTMENT_ID  AND fcru2.IS_DEPARTMENT_YN = {{ var('fact_patient_referral')['IS_DEPARTMENT_YN'] }}
		left join {{ source("helix_analytics_de_proj_cdw", "DIM_DEPARTMENT") }} q ON q.NATIVE_DEPARTMENT_ID = CAST(o.NATIVE_DEPT_ID as varchar)
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_FACILITY_CAREUNIT") }}  fcru3 ON fcru3.NATIVE_DEPARTMENT_ID = p.NATIVE_DEPARTMENT_ID  AND fcru3.IS_DEPARTMENT_YN = {{ var('fact_patient_referral')['IS_DEPARTMENT_YN'] }}
		left join {{ ref('helix_stg_daily_epic_stg_clarity_cdw_fin_department_grouper_custom') }} r ON r.DEPARTMENT_ID = q.NATIVE_DEPARTMENT_ID 
	WHERE b.NON_MED_ORDER_TYPE_DESCRIPTION =  {{ var('fact_patient_referral')['NONMEDORDERTYPEDESC'] }} 
		AND a.NATIVE_NON_MED_ORDER_STATUS_ID <> {{ var('fact_patient_referral')['Canceled'] }} 
		AND fcru.NATIVE_SERVICE_AREA_ID ={{ var('fact_patient_referral')['NATIVE_SERVICE_AREA_ID'] }}
		AND TRUNC(a.ORDER_CREATE_DATETIME,'DAY') between {{ var('fact_patient_referral')['ORDER_START_DT'] }}  
		AND  {{ var('fact_patient_referral')['CREATE_END_DT'] }}
		and TRUNC(o.APPOINTMENT_CREATED_DATE,'DAY') <=  {{ var('fact_patient_referral')['CREATE_END_DT'] }}
		AND h.NATIVE_PROCEDURE_ID in ({{ var('fact_patient_referral')['NATIVEPROCEDURECODEID'] }}, {{ var('fact_patient_referral')['NATIVEPROCEDURECODEID1'] }})
		AND a.DATA_SOURCE_NAME={{ var('fact_patient_referral')['Source_system'] }}
		AND o.APPOINTMENT_STATUS_ID IN {{ var('fact_patient_referral')['APPTSTATUSID'] }}
		AND TRUNC(o.APPOINTMENT_DATETIME,'DAY') >= TRUNC(a.ORDER_CREATE_DATETIME,'DAY')
	ORDER by c.NATIVE_MRN, h.PROCEDURE_NAME, TRUNC(a.ORDER_CREATE_DATETIME,'DAY' )
),
------  Orders w final visit info from linked and manual mapping----------
-- Part 5 -- changes made

Mapped_Linked_Combined AS (
	select
		distinct
		a.NATIVEMRN,
		a.ORDER_name,
		a.order_name_id,
		concat (a.NATIVEMRN,a.order_name_id )as MRN_Order_ID,
		a.procedure_order_epic_id,
		a.REFERRALEPICID,
		a.order_date,
		a.ordering_ctb_1,
		a.Target_CTB_1,
		a.Target_CTB_1_Spec,
		a.Min_Appt_Made_Dt_final,
		a.Min_Appt_Dt,
		-- updated formulas below to use a default date of order date when appt made and/or appt date is prior to order date,
		b.Min_Appt_Made_Dt_final as linked_made_dt_actual,
		b.Min_Appt_Dt as linked_appt_dt_actual,
		case when b.Min_Appt_Made_Dt_final  < a.order_date then a.order_date else b.Min_Appt_Made_Dt_final end as linked_made_dt,
		case when b.Min_Appt_Dt  < a.order_date then a.order_date else b.Min_Appt_Dt end as linked_appt_dt,
		case when a.Min_Appt_Made_Dt_final is null  then case when b.Min_Appt_Made_Dt_final  < a.order_date then a.order_date
		else b.Min_Appt_Made_Dt_final end else a.Min_Appt_Made_Dt_final  end as final_appt_made_dt,
		case when trunc(a.Min_Appt_Dt,'DAY') is null then case when trunc(b.Min_Appt_Dt,'DAY')  < trunc(a.order_date,'DAY') then trunc(a.order_date,'DAY') else trunc(b.Min_Appt_Dt,'DAY') end else trunc(a.Min_Appt_Dt,'DAY') end as final_appt_date,
		a.ref_to_prov,
		a.ref_to_prov_ID,
		a.ref_to_prov_prim_spec,
		a.Referred_to_Prov_Spec,
		a.Referred_to_Spec,
		a.referred_to_dept,
		a.Referred_to_Dept_id,
		a.referred_to_dept_Spec,
		a.referred_to_dept_SA,
        a.LAST_MODIFIED_DATE
	from Mapped_Visits_Combined a
		left join Linked_Visits b on a.Procedure_Order_Epic_Id=b.Procedure_Order_Epic_Id and b.ags_order_linked= 1
	where a.ags_order=1
),

---------- final unduplicated converted MRN Order Proc ID--------
-- Part 6
Final_Combined AS (
	select
		TO_CHAR(ADD_MONTHS(CURRENT_DATE, -1), 'YYYYMM') AS Report_Period,
		a.NATIVEMRN,
		a.MRN_ORDER_ID,
		a.PROCEDURE_ORDER_EPIC_ID,
		a.REFERRALEPICID, 
		a.ORDER_NAME, 
		a.ORDER_NAME_ID,
		a.ORDER_DATE, 
		b.PERIOD_NUMBER AS order_period,
		a.ORDERING_CTB_1, 
		a.TARGET_CTB_1, 
		a.TARGET_CTB_1_SPEC, 
		'converted' as converted,
		1 as Converted_Count,
		0 as Opportunity_Count,
		a.FINAL_APPT_MADE_DT,
		c.PERIOD_NUMBER AS final_appt_made_period,
		a.FINAL_APPT_DATE,
		d.PERIOD_NUMBER AS final_appt_date_period,
                
        ABS(DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_MADE_DT)) AS Order_to_Appt_Made_Lag,
        CASE 
            WHEN (DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_MADE_DT)) <= 30 THEN '0'
            WHEN (DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_MADE_DT)) BETWEEN 31 AND 60 THEN '1'
            WHEN (DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_MADE_DT)) BETWEEN 61 AND 90 THEN '2'
            WHEN (DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_MADE_DT)) BETWEEN 91 AND 120 THEN '3'
            WHEN (DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_MADE_DT)) BETWEEN 121 AND 150 THEN '4'
            WHEN (DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_MADE_DT)) BETWEEN 151 AND 180 THEN '5'
            WHEN (DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_MADE_DT)) BETWEEN 181 AND 210 THEN '6'
            WHEN (DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_MADE_DT)) > 210 THEN '999'
            ELSE ''
        END AS Order_to_Appt_Made_Lag_Age,
        -- Calculate the lag in days, set to 0 if negative
        CASE 
            WHEN DATEDIFF('day', a.FINAL_APPT_DATE, a.FINAL_APPT_MADE_DT) < 0 THEN 0
            ELSE DATEDIFF('day', a.FINAL_APPT_DATE, a.FINAL_APPT_MADE_DT)
        END AS Appt_Made_to_Appt_Dt_Lag,

        -- Bucket the lag into age groups
        CASE
            WHEN DATEDIFF('day', a.FINAL_APPT_DATE, a.FINAL_APPT_MADE_DT) <= 30 THEN '0'
            WHEN DATEDIFF('day', a.FINAL_APPT_DATE, a.FINAL_APPT_MADE_DT) BETWEEN 31 AND 60 THEN '1'
            WHEN DATEDIFF('day', a.FINAL_APPT_DATE, a.FINAL_APPT_MADE_DT) BETWEEN 61 AND 90 THEN '2'
            WHEN DATEDIFF('day', a.FINAL_APPT_DATE, a.FINAL_APPT_MADE_DT) BETWEEN 91 AND 120 THEN '3'
            WHEN DATEDIFF('day', a.FINAL_APPT_DATE, a.FINAL_APPT_MADE_DT) BETWEEN 121 AND 150 THEN '4'
            WHEN DATEDIFF('day', a.FINAL_APPT_DATE, a.FINAL_APPT_MADE_DT) BETWEEN 151 AND 180 THEN '5'
            WHEN DATEDIFF('day', a.FINAL_APPT_DATE, a.FINAL_APPT_MADE_DT) BETWEEN 181 AND 210 THEN '6'
            WHEN DATEDIFF('day', a.FINAL_APPT_DATE, a.FINAL_APPT_MADE_DT) > 210 THEN '999'
            ELSE ''
        END AS Appt_Made_to_Appt_Dt_Lag_age,
        DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_DATE) AS Order_to_Appt_Dt_Lag,
        CASE
            WHEN DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_DATE) <= 30 THEN '0'
            WHEN DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_DATE) BETWEEN 31 AND 60 THEN '1'
            WHEN DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_DATE) BETWEEN 61 AND 90 THEN '2'
            WHEN DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_DATE) BETWEEN 91 AND 120 THEN '3'
            WHEN DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_DATE) BETWEEN 121 AND 150 THEN '4'
            WHEN DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_DATE) BETWEEN 151 AND 180 THEN '5'
            WHEN DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_DATE) BETWEEN 181 AND 210 THEN '6'
            WHEN DATEDIFF('day', a.ORDER_DATE, a.FINAL_APPT_DATE) > 210 THEN '999'
            ELSE ''
        END AS Order_to_Appt_Dt_Lag_Age,
        a.LAST_MODIFIED_DATE
	FROM Mapped_Linked_Combined a
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DATE") }} b ON TRUNC(a.ORDER_DATE,'DAY') = b.ACTUAL_DATE
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DATE") }} c ON TRUNC(a.FINAL_APPT_MADE_DT,'DAY') = c.ACTUAL_DATE
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DATE") }} d ON TRUNC(a.FINAL_APPT_DATE,'DAY')= d.ACTUAL_DATE
	where
		a.final_appt_date is not NULL


union
-------------- final unduplicated unconverted MRN Order Proc ID-----
	select
		TO_CHAR(ADD_MONTHS(CURRENT_DATE, -1), 'YYYYMM') AS Report_Period,
		a.NATIVEMRN,
		a.MRN_ORDER_ID,
		a.PROCEDURE_ORDER_EPIC_ID,
		a.REFERRALEPICID, 
		a.ORDER_NAME, 
		a.ORDER_NAME_ID,
		a.ORDER_DATE, 
		b.PERIOD_NUMBER AS order_period,
		
		a.ORDERING_CTB_1, 
		a.TARGET_CTB_1, 
		a.TARGET_CTB_1_SPEC,
		'unconverted opportunity' as converted,
		0 as Converted_Count,
		1 as Opportunity_Count,
		to_date(null,'mm/dd/yyyy') as final_appt_made_dt,
		to_number(NULL,1) AS final_appt_made_period,
		to_date(null,'mm/dd/yyyy') AS final_appt_date,
		to_number(NULL,1) AS final_appt_date_period,
		to_number(NULL,1) AS Order_to_Appt_Made_Lag,
		'null' as Order_to_Appt_Made_Lag_Age,
		to_number(NULL,1) AS Appt_Made_to_Appt_Dt_Lag,
		'null' AS Appt_Made_to_Appt_Dt_Lag_age,
		to_number(NULL,1) AS Order_to_Appt_Dt_Lag,
		'null' as Order_to_Appt_Dt_Lag_Age,
        a.LAST_MODIFIED_DATE
	FROM Mapped_Linked_Combined a
		LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DATE") }} b ON TRUNC(a.ORDER_DATE,'DAY') = b.ACTUAL_DATE
	where a.final_appt_date is NULL
), 

---final-----part 7
FINAL_CTE as (
    SELECT
        distinct
        a.Report_Period,
        o.PATIENT_ID_SK AS patientkey,
        a.NATIVEMRN,
        a.MRN_ORDER_ID,
        nonmed.NONMEDORDERkey  AS procedure_order_key,
        a.PROCEDURE_ORDER_EPIC_ID,
        d.REFERRAL_KEY,
        a.REFERRALEPICID, 
        a.ORDER_NAME, 
        a.ORDER_NAME_ID,
        a.ORDER_DATE, 
        a.order_period,
        a.ORDERING_CTB_1, 
        a.TARGET_CTB_1, 
        a.TARGET_CTB_1_SPEC,
        a.converted,
        a.Converted_Count,
        a.Opportunity_Count,
        --e.DATEKEY AS FINAL_APPT_MADE_datekey,
        a.FINAL_APPT_MADE_DT
        ,a.final_appt_made_period,
        --,f.DATEKEY AS FINAL_APPT_DATEKEY,
        a.FINAL_APPT_DATE,
        a.final_appt_date_period,
        a.Order_to_Appt_Made_Lag,
        a.Order_to_Appt_Made_Lag_Age,
        a.Appt_Made_to_Appt_Dt_Lag,
        a.Appt_Made_to_Appt_Dt_Lag_age,
        a.Order_to_Appt_Dt_Lag,
        a.Order_to_Appt_Dt_Lag_Age,
        --,g.DATEKEY AS Min_Appt_Made_Datekey_final,
        b.Min_Appt_Made_Dt_final,
        --,h.DATEKEY AS Min_Appt_Ddatekey
        b.Min_Appt_Dt,
        --,i.DATEKEY AS linked_made_datekey_actual
        b.linked_made_dt_actual,
        --,j.DATEKEY AS linked_appt_datekey_actual
        b.linked_appt_dt_actual,
        --,k.DATEKEY AS linked_made_datekey
        b.linked_made_dt,
        --,l.DATEKEY AS linked_appt_datekey,
        b.linked_appt_dt,
        m.ReferredToProviderKey,
        b.ref_to_prov,
        b.ref_to_prov_ID,
        --,b.ref_to_prov_prim_SA,
        b.ref_to_prov_prim_spec,
        b.Referred_to_Prov_Spec,
        b.Referred_to_Spec,
        --,n.DEPARTMENT_KEY
        --,b.Referred_to_Dept_id,
        b.referred_to_dept,
        b.referred_to_dept_Spec,
        b.referred_to_dept_SA,
        a.LAST_MODIFIED_DATE
    from Final_Combined  a
        left join Mapped_Linked_Combined b on a.PROCEDURE_ORDER_EPIC_ID=b.PROCEDURE_ORDER_EPIC_ID
        LEFT JOIN (SELECT NATIVE_NON_MED_ORDER_ID , max(NON_MED_ORDER_ID_SK) AS NONMEDORDERkey  FROM {{ source("helix_analytics_de_proj_cdw", "FACT_NON_MEDICATION_ORDER") }} WHERE  DATA_SOURCE_NAME={{ var('fact_patient_referral')['Source_system'] }}
        GROUP BY NATIVE_NON_MED_ORDER_ID) NONMED ON nonmed.NATIVE_NON_MED_ORDER_ID = a.PROCEDURE_ORDER_EPIC_ID
        LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_fin_referral') }} d ON a.REFERRALEPICID = d.REFERRALEPICID
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DATE") }} e ON e.ACTUAL_DATE = TRUNC(a.FINAL_APPT_MADE_DT, 'DAY')
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DATE") }} f ON f.ACTUAL_DATE = TRUNC(a.FINAL_APPT_DATE, 'DAY')
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DATE") }} g ON g.ACTUAL_DATE = TRUNC(b.Min_Appt_Made_Dt_final, 'DAY')
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DATE") }} h ON h.ACTUAL_DATE = TRUNC(b.Min_Appt_Dt, 'DAY')
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DATE") }} i ON i.ACTUAL_DATE = TRUNC(b.linked_made_dt_actual, 'DAY')
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DATE") }} j ON j.ACTUAL_DATE = TRUNC(b.linked_appt_dt_actual, 'DAY')
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DATE") }} k ON k.ACTUAL_DATE = TRUNC(b.linked_made_dt, 'DAY')
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DATE") }} l ON l.ACTUAL_DATE = TRUNC(b.linked_appt_dt, 'DAY')
        LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_fin_referral') }} m ON m.native_ReferredToProviderID = b.ref_to_prov_ID
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_DEPARTMENT") }} n ON n.DEPARTMENT_ID_SK =  b.Referred_to_Dept_id
        LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PATIENT") }}  o ON o.NATIVE_MRN = a.NATIVEMRN AND o.DATA_SOURCE_NAME = {{ var('fact_patient_referral')['Source_system'] }}
    order by
    a.ORDER_NAME, 
    a.NATIVEMRN,
    a.ORDER_DATE,
    a.ORDERING_CTB_1
)
        
SELECT 
    COALESCE(
            (SELECT MAX(FACT_ORDER_REFERRAL_ID) 
            FROM {{ this }}), 0
        ) + ROW_NUMBER() OVER (ORDER BY CTE.patientkey) AS FACT_ORDER_REFERRAL_ID,
    CTE.Report_Period AS REPORT_PERIOD,
    CTE.patientkey AS PATIENT_ID,
    CTE.MRN_ORDER_ID AS NATIVE_MRN_ORDER_ID,
    CTE.PROCEDURE_ORDER_KEY AS PROCEDURE_ORDER_ID,
    CTE.NATIVEMRN AS NATIVE_MRN_ID,
    CTE.PROCEDURE_ORDER_EPIC_ID AS NATIVE_PROCEDURE_ORDER_EPIC_ID,
    CTE.REFERRALEPICID  AS REFERRAL_EPIC_ID,
    CTE.REFERRAL_KEY AS REFERRAL_KEY,
    CTE.ORDER_NAME  AS ORDER_NAME,
    CTE.ORDER_NAME_ID AS ORDER_NAME_ID,
    CTE.ORDER_DATE  AS ORDER_DATE,
    CTE.ORDER_PERIOD AS ORDER_PERIOD,
    CTE.ORDERING_CTB_1  AS ORDERING_CTB_1,
    CTE.TARGET_CTB_1  AS TARGET_CTB_1,
    CTE.TARGET_CTB_1_SPEC AS TARGET_CTB_1_SPEC,
    CTE.CONVERTED AS CONVERTED,
    CTE.CONVERTED_COUNT AS CONVERTED_COUNT,
    CTE.OPPORTUNITY_COUNT AS OPPORTUNITY_COUNT,
    CTE.FINAL_APPT_MADE_DT AS FINAL_APPOINTMENT_MADE_DATE,
    CTE.FINAL_APPT_MADE_PERIOD AS FINAL_APPOINTMENT_MADE_PERIOD,
    CTE.FINAL_APPT_DATE AS FINAL_APPOINTMENT_DATE,
    CTE.FINAL_APPT_DATE_PERIOD AS FINAL_APPOINTMENT_DATE_PERIOD,
    CTE.Order_to_Appt_Made_Lag AS ORDER_TO_APPOINTMENT_MADE_LAG,
    CTE.Order_to_Appt_Made_Lag_Age AS ORDER_TO_APPOINTMENT_MADE_LAG_AGE,
    CTE.Appt_Made_to_Appt_Dt_Lag AS APPOINTMENT_MADE_TO_APPOINTMENT_DATE_LAG,
    CTE.Appt_Made_to_Appt_Dt_Lag_age AS APPOINTMENT_MADE_TO_APPOINTMENT_DATE_LAG_AGE,
    CTE.Order_to_Appt_Dt_Lag AS ORDER_TO_APPOINTMENT_DATE_LAG,
    CTE.Order_to_Appt_Dt_Lag_Age AS ORDER_TO_APPOINTMENT_DATE_LAG_AGE,
    CTE.Min_Appt_Made_Dt_final AS MIN_APPOINTMENT_MADE_DATE_FINAL,
    CTE.Min_Appt_Dt AS MIN_APPOINTMENT_DATE,
    CTE.linked_made_dt_actual AS LINKED_MADE_DATE_ACTUAL,
    CTE.linked_appt_dt_actual AS LINKED_APPOINTMENT_DATE_ACTUAL,
    CTE.linked_made_dt AS LINKED_MADE_DATE,
    CTE.linked_appt_dt AS LINKED_APPOINTMENT_DATE,
    CTE.ref_to_prov AS REF_TO_PROVIDER,
    CTE.ref_to_prov_ID AS REF_TO_PROVIDER_ID,
    CTE.ReferredToProviderKey AS REFERRED_TO_PROV_ID,
    CTE.ref_to_prov_prim_spec AS REF_TO_PROV_PRIM_SPEC,
    CTE.Referred_to_Prov_Spec AS REFERRED_TO_PROV_SPEC,
    CTE.Referred_to_Spec AS REFERRED_TO_SPEC,
    CTE.referred_to_dept AS REFERRED_TO_DEPT,
    CTE.referred_to_dept_Spec AS REFERRED_TO_DEPARTMENT_SPEC,
    CTE.referred_to_dept_SA AS REFERRED_TO_DEPARTMENT_SA,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    FINAL_CTE as CTE
    

{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_PATIENT_REFERRAL.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}


        
