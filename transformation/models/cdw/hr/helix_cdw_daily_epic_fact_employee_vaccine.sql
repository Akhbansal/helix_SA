
--Model to load incremental data from FACT_EMPLOYEE_VACCINE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_EMPLOYEE_VACCINE',
    unique_key='EMPLOYEE_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_ZC_ADM_SOURCE'),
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

WITH pivoted_registry AS (
    SELECT *
    FROM (
        SELECT
            b.networked_id,
            r.rule_name,
            a.METRIC_STRING_VALUE
        FROM {{ source('helix_analytics_de_proj_raw','RAW_REG_DATA_METRICS') }} a
        JOIN {{ source('helix_analytics_de_proj_raw','RAW_REGISTRY_DATA_INFO') }} b
            ON b.record_id = a.record_id
        JOIN {{ source('helix_analytics_de_proj_raw','RAW_CL_CHRG_EDIT_RULE') }} r
            ON r.rule_id = a.metrics_id
        WHERE a.metrics_id IN (
            3347042,97442,3339066,97443,3346884,3346893,346889,3347072,3347074,3347075,3347078,3347408,3349755,
            3339066,3347042,97442,3347408,3346258,3346259,3346260,3346263,3346264,3346890,97443,
            3346169,3346888,3347071,3347408,3365977,3347073,3347077
        )
    )
    PIVOT (
        MAX(METRIC_STRING_VALUE) FOR rule_name IN (
            'DM Patient Employment Occupation',
            'DM EZID ID Number',
            'DM Patient Employer',
            'DM Patient Employment Status',
            'DM MHS HCW Vaccine Program Role',
            'DM Influenza Vaccine HMT Status',
            'DM Most Recent Flu Shot Date In Last Year (Local and External Data)',
            'DM Influenza Vaccine HMT Discontinue Reason',
            'DM Influenza Vaccine HMT Discontinue Comment',
            'DM Influenza Vaccine HMT Postpone Reason',
            'DM Influenza Vaccine HMT Postpone Comment',
            'DM Influenza Vaccine HMT Postpone Until Date',
            'DM Does Patient Have Flu Shot Administered Locally',
            -- covid
            'DM Count of Pfizer COVID-19 Vaccines (Local and External Data)',
            'DM Count of Moderna COVID-19 Vaccines (Local and External Data)',
            'DM Count of Janssen COVID-19 Vaccines (Local and External Data)',
            'DM Count of AstraZeneca COVID-19 Vaccines (Local and External Data)',
            'DM Count of Unspecified COVID-19 Vaccines (Local and External Data)',
            'DM Count of 23-24 Formula COVID-19 Vaccines (Local and External Data)',
            'DM Last COVID-19 Imm Date (Local and External Data)',
            'DM COVID-19 Vaccine HMT Status',
            'DM COVID-19 Vaccine HMT Discontinue Reason',
            'DM COVID-19 Vaccine HMT Discontinue Comment',
            'DM COVID-19 Vaccine HMT Postpone Reason',
            'DM COVID-19 Vaccine HMT Postpone Comment'
        )
    )
),

Registry AS (
    SELECT
        networked_id,
        "'DM Patient Employment Occupation'" AS Occupation,
        SUBSTR('DM EZID ID Number', 3, 6) AS MMC_EZID,
        "'DM Patient Employer'" AS employer,
        "'DM Patient Employment Status'" AS Emp_status,
        "'DM MHS HCW Vaccine Program Role'" AS HCW_Role,
        'MMC Employee' AS NHSN_Report_Category,
        "'DM Influenza Vaccine HMT Status'" AS Flu_Status,
        dat.CALENDAR_DT AS last_Flu_date,
        "'DM Influenza Vaccine HMT Discontinue Reason'" AS discontine_Reason,
        "'DM Influenza Vaccine HMT Discontinue Comment'" AS discontine_comment,
        "'DM Influenza Vaccine HMT Postpone Reason'" AS Postpone_Reason,
        "'DM Influenza Vaccine HMT Postpone Comment'" AS Postpone_Comment,
        dat1.CALENDAR_DT AS Postpone_Until_Date,
        "'DM Does Patient Have Flu Shot Administered Locally'" AS administer_local,
        NVL("'DM Count of Pfizer COVID-19 Vaccines (Local and External Data)'", 0) AS Pfizer_counts,
        NVL("'DM Count of Moderna COVID-19 Vaccines (Local and External Data)'", 0) AS Moderna_counts,
        NVL("'DM Count of Janssen COVID-19 Vaccines (Local and External Data)'", 0) AS Janssen_counts,
        NVL("'DM Count of AstraZeneca COVID-19 Vaccines (Local and External Data)'", 0) AS AstraZeneca_counts,
        NVL("'DM Count of Unspecified COVID-19 Vaccines (Local and External Data)'", 0) AS Unspecified_counts,
        NVL("'DM Count of 23-24 Formula COVID-19 Vaccines (Local and External Data)'", 0) AS new_Covid_Vac_counts,
        dat2.CALENDAR_DT AS last_immune_date,
        "'DM COVID-19 Vaccine HMT Status'" AS VAC_Status,
        "'DM COVID-19 Vaccine HMT Discontinue Reason'" AS COVID_discontine_Reason,
        "'DM COVID-19 Vaccine HMT Discontinue Comment'" AS COVID_discontine_comment,
        "'DM COVID-19 Vaccine HMT Postpone Reason'" AS COVID_postpone_reason,
        "'DM COVID-19 Vaccine HMT Postpone Comment'" AS COVID_Postpone_Comment
    FROM pivoted_registry
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_DATE_DIMENSION') }} dat
        ON dat.EPIC_DTE = CAST("'DM Most Recent Flu Shot Date In Last Year (Local and External Data)'" AS NUMBER)
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_DATE_DIMENSION') }} dat1
        ON dat1.EPIC_DTE = CAST("'DM Influenza Vaccine HMT Postpone Until Date'" AS NUMBER)
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_DATE_DIMENSION') }} dat2
        ON dat2.EPIC_DTE = CAST("'DM Last COVID-19 Imm Date (Local and External Data)'" AS NUMBER)
    WHERE 'DM EZID ID Number' IS NOT NULL
    ORDER BY MMC_EZID)


, date_cutoffs AS (
SELECT
        CASE
            WHEN TO_CHAR(CURRENT_DATE(), 'MM') IN ('04', '05', '06', '07')
                THEN (SELECT MAX(actual_date) FROM {{ source('helix_analytics_de_proj_cdw','DIM_DATE') }} WHERE DAY(actual_date) = 31
  AND MONTH(actual_date) = 3 AND actual_date < CURRENT_DATE())
            ELSE (SELECT MIN(actual_date) FROM {{ source('helix_analytics_de_proj_cdw','DIM_DATE') }} WHERE DAY(actual_date) = 31
  AND MONTH(actual_date) = 3 AND actual_date > CURRENT_DATE())
        END AS cutoff_actual_date
),


emp_data AS (
    SELECT
        CASE
            WHEN PERSONNEL_AREA = 'MMC-Wakefield' AND org_unit_numerator IN (20000661, 20000666, 20100052, 20101142) THEN 'Wakefield Rehab'
            WHEN cost_center_number IN ('0000020032', '0000020050', '0000020047') THEN 'FORDHAM HOMECARE'
            WHEN PERSONNEL_AREA IN (
                'Bronx Community Health Network', 'Bronx RHIO', 'CMO The Care Mgmt Company', 'Gunhill MRI PC',
                'Monte Hosp Housing Section II', 'Montefiore Health Systems', 'Montefiore IT', 'Montefiore Residential Corp I',
                'Mosholu Preservations Corp', 'North Ambulatory Care Ctr', 'Univ Behavioral Associates'
            ) THEN 'MMC-Moses'
            WHEN DISTRIBUTION_POINT IN (
                '180005', '180010','180011','180014', '180015','180025', '180035','180040', '180045',
                '180055', '180070', '180115', '180120','180125', '180130','180135'
            ) THEN 'MMC-Moses'
            ELSE PERSONNEL_AREA
        END AS edw_campus,
        SUBSTR(EMPLOYEE_ID_SK, 3, 6) as EDW_EZID,------SUBSTR(a.ezid, 3, 6) AS edw_ezid,
        REPLACE(a.employee_name, '  ', ' ') AS edw_employee_name,
        CASE
            WHEN REPLACE(vice_president, '  ', ' ') = REPLACE(employee_name, '  ', ' ')
                THEN REPLACE(manager_name, '  ', ' ')
            ELSE REPLACE(vice_president, '  ', ' ')
        END AS edw_vice_president,
        a.employee_status AS edw_employee_status,
        a.cost_center_number AS edw_cost_center_number,
        a.cost_center_description AS edw_cost_center_description,
        a.job_title AS edw_job_title,
        a.employee_group AS edw_employee_group,
        a.employee_subgroup AS edw_employee_subgroup,
        a.personnel_area AS edw_personnel_area,
        a.personnel_subarea AS edw_personnel_subarea,
        a.org_unit_numerator AS edw_org_unit_number,
        a.organizational_unit AS edw_organizational_unit,
        a.job_cluster AS edw_job_cluster,
        a.loa_status AS edw_loa_status,
        a.manager_name AS edw_manager_name,
        a.email_address AS edw_email_address,
        a.PRIMARY_PHONE AS edw_phone,
        CASE WHEN a.patient_facing_flag_yn = 'Y' THEN 'Pt. Facing' ELSE 'Not Pt. Facing' END AS patient_facing, 
       td.actual_date AS edw_termination_date,
        hd.actual_date AS edw_hire_date,
        a.fte_percent AS edw_fte_percent
    FROM {{ source('helix_analytics_de_proj_cdw','DIM_EMPLOYEE') }} a
CROSS JOIN date_cutoffs d
LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DATE') }} td
    ON td.actual_date = a.termination_date
LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DATE') }} hd
    ON hd.actual_date = GREATEST(a.rehire_date, a.hire_date)
    WHERE
        (employee_status = 'Active'
         OR termination_date > d.cutoff_actual_date)
        AND GREATEST(rehire_date, hire_date) < d.cutoff_actual_date
        AND PERSONNEL_AREA NOT IN ('LWE MNR New Rochelle', 'LWE SECC Schaffer', 'LWE MMV Mount Vernon')
),

emp_vp AS (
    SELECT
        edw_ezid,
        edw_employee_name,
        edw_vice_president,
        1 AS vp_rollup_level
    FROM emp_data
    WHERE edw_employee_name = 'PHILIP O OZUAH'
    UNION ALL
    SELECT
        e.edw_ezid,
        e.edw_employee_name,
        e.edw_vice_president,
        ev.vp_rollup_level + 1
    FROM emp_data e
    JOIN emp_vp ev ON e.edw_vice_president = ev.edw_employee_name
),

emp_vp_email AS (
    SELECT
        a.edw_ezid,
        a.edw_employee_name,
        a.edw_vice_president,
        a.vp_rollup_level,
        b.edw_ezid AS vp_ezid,
        b.edw_email_address AS vp_email_address
    FROM emp_vp a
    LEFT JOIN emp_data b ON b.edw_employee_name = a.edw_vice_president
),

flu_season_dates AS (
    SELECT
        (SELECT MAX(actual_date) FROM {{ source('helix_analytics_de_proj_cdw','DIM_DATE') }} WHERE DAY(actual_date) = 1 AND MONTH(actual_date) = 8 AND actual_date < TRUNC(CURRENT_DATE, 'YEAR')) AS season_start_date,
        (SELECT MAX(date_key) FROM {{ source('helix_analytics_de_proj_cdw','DIM_DATE') }} WHERE DAY(actual_date) = 1 AND MONTH(actual_date) = 8 AND actual_date < TRUNC(CURRENT_DATE, 'YEAR')) AS season_start_date_key,
        CASE WHEN TO_CHAR(ADD_MONTHS(CURRENT_DATE, 0), 'MM') = '07'
            THEN (SELECT MAX(actual_date) FROM {{ source('helix_analytics_de_proj_cdw','DIM_DATE') }} WHERE DAY(actual_date) = 30  AND MONTH(actual_date) = 6 AND actual_date < CURRENT_DATE)
            ELSE (SELECT MIN(actual_date) FROM {{ source('helix_analytics_de_proj_cdw','DIM_DATE') }} WHERE DAY(actual_date) = 30  AND MONTH(actual_date) = 6 AND actual_date < CURRENT_DATE)
        END AS season_end_date,
        CASE WHEN TO_CHAR(ADD_MONTHS(CURRENT_DATE, 0), 'MM') = '07'
            THEN (SELECT MAX(DATE_KEY) FROM {{ source('helix_analytics_de_proj_cdw','DIM_DATE') }} WHERE DAY(actual_date) = 30  AND MONTH(actual_date) = 6 AND actual_date < CURRENT_DATE)
            ELSE (SELECT MIN(DATE_KEY) FROM {{ source('helix_analytics_de_proj_cdw','DIM_DATE') }} WHERE DAY(actual_date) = 30  AND MONTH(actual_date) = 6 AND actual_date < CURRENT_DATE)
        END AS season_end_date_key
),

vac AS (
    select  
              case when last_Flu_date between d.season_start_date and d.season_end_date and administer_local = 1 
                   then 'Received the Flu Shot Locally' 
                   when last_Flu_date between d.season_start_date and d.season_end_date and nvl(administer_local,0) != 1  
                   then 'Received the Flu Shot Elsewhere' 
                   when Flu_Status = 'Discontinued' and discontine_Reason = 'Patient Refuses'  then 'Declined the Flu Shot' 
                   when Flu_Status = 'Postponed' and Postpone_Reason  = 'Patient Declines Flu Vaccine This Season'  then 'Declined the Flu Shot' 
                   when Flu_Status = 'Postponed' then 'Other Postponed'
                   when Flu_Status = 'Discontinued' and discontine_Reason in('History of Guillian-Barre','Severe allergic reaction to vaccine or ingredient', 'Not a Candidate' ) 
                   then 'Medical Contraindication'
                   when Flu_Status = 'Discontinued' then 'Other Discontinued'
                   when (Flu_Status = 'Overdue' or Flu_Status = 'Not Due' or Flu_Status is null) then 'Unknown Status'
                   else 'Unspecified' 
              end as category,
              p.pat_id, 
              p.pat_mrn_id,
              p.pat_last_name as Last_name,
              p.pat_first_name as First_name,
              p.birth_date as DOB,
              ps.PATIENT_STATUS_DESCRIPTION as Pat_status,
              Registry.Occupation,
              Registry.MMC_EZID,
              et.name as Emp_status,
              Registry.HCW_Role,
              NHSN_Report_Category,
              Registry.employer,
              Registry.Flu_Status,
              Registry.last_Flu_date as last_Flu_date,
              Registry.discontine_Reason,
              Registry.discontine_comment,
              Registry.Postpone_Reason,
              Registry.Postpone_Comment,
              Registry.Postpone_Until_Date,
              Registry.administer_local,
              d.season_start_date,
              d.season_end_date,
              emp.*,
              vp.vp_rollup_level,
              vp.vp_ezid,
              vp.vp_email_address,
			  --covid
			  case when last_immune_date >= to_date('9/1/2024','mm/dd/yyyy')  then 'Covid Current Vaccine'
			  when (vac_status = 'Discontinued'  and COVID_discontine_Reason = 'Patient Refuses')
			  or (vac_Status = 'Postponed' and covid_Postpone_Reason  = 'Patient Declines Flu Vaccine This Season')
			  then 'Decline Covid Vaccine'
			  when vac_status = 'Postponed'  then 'Other Postponed'
			  when vac_Status = 'Discontinued' and COVID_discontine_Reason in('History of Guillian-Barre','Severe allergic reaction to vaccine or ingredient', 'Not a Candidate') 
                   then 'Medical Contraindication'
			  when  vac_Status = 'Discontinued' then 'Other Discontinued'
			  when  (vac_Status = 'Overdue' or vac_Status = 'Not Due' or vac_Status is null or vac_Status = 'Completed') 
			  then 'Unknown Status'   else 'Unspecified'   end as covid_category,
				Registry.Pfizer_counts,
				Registry.Moderna_counts,
				Registry.Janssen_counts
               , Registry.AstraZeneca_counts
			   , Registry.Unspecified_counts
				,Registry.new_Covid_Vac_counts 
				,Registry.last_immune_date
				,Registry.VAC_Status
				, Registry.COVID_discontine_Reason
				, Registry.COVID_discontine_comment
				, Registry.COVID_postpone_reason
				, Registry.COVID_Postpone_Comment
                ,p.LAST_MODIFIED_DATE
          from  Registry 
          join {{ source('helix_analytics_de_proj_stg','STG_CLARITY_PATIENT') }} p on p.pat_id = Registry.networked_id and p.is_test_pat_yn = 'N' ----clarity.patient@clrprod p on p.pat_id = Registry.networked_id 
  ----clarity.patient_3@clrprod p3 on p3.pat_id = p.pat_id and p3.is_test_pat_yn = 'N'
          join flu_season_dates d on 1 = 1
          left join {{ source('helix_analytics_de_proj_raw','RAW_ZC_EMPY_STATUS') }}    et on et.EMPY_STATUS_C = p.EMPY_STATUS_C ----clarity.ZC_EMPY_STAT@clrprod et on et.EMPY_STAT_C = p.EMPY_STATUS_C
          left join {{ source('helix_analytics_de_proj_cdw','DIM_PATIENT_STATUS') }} ps on ps.NATIVE_PATIENT_STATUS_ID = p.PAT_STATUS ----clarity.ZC_PATIENT_STATUS@clrprod ps on ps.PATIENT_STATUS_C = p.PAT_STATUS_C
          join emp_data emp on emp.edw_ezid = Registry.MMC_EZID
          join emp_vp_email vp on vp.edw_ezid = emp.edw_ezid
          where (p. PAT_STATUS_C = 1 or p. PAT_STATUS_C is null)
)

SELECT 
            a.mmc_ezid as EMPLOYEE_ID,
            a.EDW_EMpLOYEE_NAME as employee_name,
            a.EDW_EMPLOYEE_STATUS as EMPLOYMENT_STATUS_ID,
            a.edw_manager_name as Supervisor,
            a.EDW_COST_CENTER_NUMBER,
            case when a.EDW_COST_CENTER_NUMBER = '0000010058' then 'HEALTH SYSTEM ENGINEERING'
            else a.EDW_COST_CENTER_DESCRIPTION end as cost_center, 
            a.EDW_JOB_TITLE as job_title, 
            a.EDW_ORG_UNIT_NUMBER as org_unit_number,
            a.EDW_ORGANIZATIONAL_UNIT as Org_unit, 
            a.PATIENT_FACING,
            a.edw_email_address as EMAIL_ADDRESS,
            a.edw_phone as emp_primary_phone,
            a.edw_hire_date as hire_date,
            a.category as flu_category,
            a.flu_status,
			a.last_Flu_date,
            a.edw_personnel_area as personnel_area,
            a.edw_campus as NHSN_campus,
            null as rollup_campus,---a.to investigate the missing column
            ---a.edw_rollup_campus as rollup_campus,
            a.edw_loa_status as loa_status,
            case when a.category = 'Received the Flu Shot Locally' 
                 then 1   else 0   end as Q_1_local,
            case when a.category = 'Received the Flu Shot Elsewhere' 
                 then 1   else 0   end as Q_2_external,
            case when a.category in ('Declined the Flu Shot', 'Other Discontinued', 'Other Postponed')  
                 then 1   else 0   end as Q_3_declined,
            case when a.category = 'Medical Contraindication' 
                 then 1   else 0   end as Q_Med,
            case when a.category = 'Unknown Status' 
                 then 1   else 0   end as Q_Unknown,
            case when a.category in ( 'Received the Flu Shot Locally', 'Received the Flu Shot Elsewhere')  
                 then 1   else 0   end as compliance_vaccinated,
            case when a.category in ( 'Received the Flu Shot Locally', 
                                      'Received the Flu Shot Elsewhere', 
                                      'Declined the Flu Shot', 
                                      'Other Discontinued', 
                                      'Other Postponed', 
                                      'Medical Contraindication' )  
                 then 1   else 0   end as completion_documented,
            case when a.EDW_EMPLOYEE_STATUS = 'Active' and a.edw_loa_status = 'On LOA' and a.flu_status = 'Unknown Status' then 'Y'
                 when a.edw_employee_group = 'Per Diem' and trim(a.edw_fte_percent) = '1.00' and a.flu_status = 'Unknown Status' then 'Y'
            else 'N'   end as EXCLUDE_INDICATOR,
			--COVID
				a.covid_category,
				a.Pfizer_counts,
				a.Moderna_counts,
				a.Janssen_counts,
                a.AstraZeneca_counts,
			    a.Unspecified_counts,
				a.new_Covid_Vac_counts ,
				a.last_immune_date,
				a.VAC_Status,
				a.COVID_discontine_Reason as COVID_DISCONTINUE_REASON,
				a.COVID_discontine_comment as COVID_DISCONTINUE_COMMENT,
				a.COVID_postpone_reason,
				a.COVID_Postpone_Comment,
			case when a.covid_category = 'Covid Current Vaccine' then 1 else 0 end as Covid_current_vaccinated,
            case when a.covid_category in ('Decline Covid Vaccine', 'Other Discontinued', 'Other Postponed')  
                 then 1  else 0   end as Covid_declined,
			case when a.covid_category = 'Medical Contraindication' then 1 else 0 end as Covid_Med,
			case when a.covid_category = 'Unknown Status' then 1 else 0  end as Covid_Unknown,
			case when a.covid_category = 'Covid Current Vaccine' then 1 else 0  end as Covid_compliance_vaccinated,
			case when a.covid_category in ( 'Covid Current Vaccine', 
                                      'Decline Covid Vaccine',
                                      'Other Discontinued', 
                                      'Other Postponed', 
                                      'Medical Contraindication' )  
                 then 1   else 0 end as Covid_completion_documented,
			a.edw_vice_president as rollup_vp,
            a.vp_rollup_level,
            a.season_start_date,
            a.season_end_date,
            a.vp_ezid,
            a.vp_email_address,
            a.LAST_MODIFIED_DATE,
            {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
        from vac a

{% if is_incremental() %}
    WHERE a.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

         