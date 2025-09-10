--DBT model for FACT_NHSN_FLU_COVID
{{ config(
    materialized='incremental',
    alias='FACT_NHSN_FLU_COVID',
    unique_key= '',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_REG_DATA_METRICS'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","{{ set_query_tagging() }}"

    ],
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

WITH Registry AS (
    SELECT
        *
    FROM
        (
            SELECT
    networked_id,
    'DM Patient Employment Occupation' AS Occupation,
    SUBSTR('DM EZID ID Number', 3, 6) AS MMC_EZID,
    'DM Patient Employer' AS employer,
    'DM Patient Employment Status' AS Emp_status,
    'DM MHS HCW Vaccine Program Role' AS HCW_Role,
    'MMC Employee' AS NHSN_Report_Category,
    'DM Influenza Vaccine HMT Status' AS Flu_Status,
    dat.CALENDAR_DT AS last_Flu_date,
    'DM Influenza Vaccine HMT Discontinue Reason' AS discontine_Reason,
    'DM Influenza Vaccine HMT Discontinue Comment' AS discontine_comment,
    'DM Influenza Vaccine HMT Postpone Reason' AS Postpone_Reason,
    'DM Influenza Vaccine HMT Postpone Comment' AS Postpone_Comment,
    dat1.CALENDAR_DT AS Postpone_Until_Date,
    'DM Does Patient Have Flu Shot Administered Locally' AS administer_local,
    NVL('DM Count of Pfizer COVID-19 Vaccines (Local and External Data)', 0) AS Pfizer_counts,
    NVL('DM Count of Moderna COVID-19 Vaccines (Local and External Data)', 0) AS Moderna_counts,
    NVL('DM Count of Janssen COVID-19 Vaccines (Local and External Data)', 0) AS Janssen_counts,
    NVL('DM Count of AstraZeneca COVID-19 Vaccines (Local and External Data)', 0) AS AstraZeneca_counts,
    NVL('DM Count of Unspecified COVID-19 Vaccines (Local and External Data)', 0) AS Unspecified_counts,
    NVL('DM Count of 23-24 Formula COVID-19 Vaccines (Local and External Data)', 0) AS new_Covid_Vac_counts,
    dat2.CALENDAR_DT AS last_immune_date,
    'DM COVID-19 Vaccine HMT Status' AS VAC_Status,
    'DM COVID-19 Vaccine HMT Discontinue Reason' AS COVID_discontine_Reason,
    'DM COVID-19 Vaccine HMT Discontinue Comment' AS COVID_discontine_comment,
    'DM COVID-19 Vaccine HMT Postpone Reason' AS COVID_postpone_reason,
    'DM COVID-19 Vaccine HMT Postpone Comment' AS COVID_Postpone_Comment
FROM (
    SELECT
        b.networked_id,
        r.rule_name,
        a.METRIC_STRING_VALUE
    FROM {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_REG_DATA_METRICS') }} a
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_REGISTRY_DATA_INFO') }} b
        ON b.record_id = a.record_id
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_CL_CHRG_EDIT_RULE') }} r
        ON r.rule_id = a.metrics_id
    WHERE metrics_id IN (
        3347042, 97442, 3339066, 97443, 3346884, 3346893, 3346889, 3347072, 3347074, 3347075,
        3347078, 3347408, 3349755, 3346258, 3346259, 3346260, 3346263, 3346264, 3346890,
        3346169, 3346888, 3347071, 3365977, 3347073, 3347077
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
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_DATE_DIMENSION') }} dat
    ON dat.EPIC_DTE = TRY_CAST('DM Most Recent Flu Shot Date In Last Year (Local and External Data)' AS NUMBER)
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_DATE_DIMENSION') }} dat1
    ON dat1.EPIC_DTE = TRY_CAST('DM Influenza Vaccine HMT Postpone Until Date' AS NUMBER)
LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_DATE_DIMENSION') }} dat2
    ON dat2.EPIC_DTE = TRY_CAST('DM Last COVID-19 Imm Date (Local and External Data)' AS NUMBER)
WHERE
    SUBSTR('DM EZID ID Number', 3, 6) IS NOT NULL
            UNION ALL
            SELECT
				networked_id,
				'DM Patient Employment Occupation' AS Occupation,
				SUBSTR('DM EZID ID Number', 3, 6) AS MMC_EZID,
				'DM Patient Employer' AS employer,
				'DM Patient Employment Status' AS Emp_status,
				'DM MHS HCW Vaccine Program Role' AS HCW_Role,
				REGADDL.NHSN_Report_Category,
				'DM Influenza Vaccine HMT Status' AS Flu_Status,
				dat.CALENDAR_DT AS last_Flu_date,
				'DM Influenza Vaccine HMT Discontinue Reason' AS discontine_Reason,
				'DM Influenza Vaccine HMT Discontinue Comment' AS discontine_comment,
				'DM Influenza Vaccine HMT Postpone Reason' AS Postpone_Reason,
				'DM Influenza Vaccine HMT Postpone Comment' AS Postpone_Comment,
				dat1.CALENDAR_DT AS Postpone_Until_Date,
				'DM Does Patient Have Flu Shot Administered Locally' AS administer_local,
				NVL('DM Count of Pfizer COVID-19 Vaccines (Local and External Data)', 0) AS Pfizer_counts,
				NVL('DM Count of Moderna COVID-19 Vaccines (Local and External Data)', 0) AS Moderna_counts,
				NVL('DM Count of Janssen COVID-19 Vaccines (Local and External Data)', 0) AS Janssen_counts,
				NVL('DM Count of AstraZeneca COVID-19 Vaccines (Local and External Data)', 0) AS AstraZeneca_counts,
				NVL('DM Count of Unspecified COVID-19 Vaccines (Local and External Data)', 0) AS Unspecified_counts,
				NVL('DM Count of 23-24 Formula COVID-19 Vaccines (Local and External Data)', 0) AS new_Covid_Vac_counts,
				dat2.CALENDAR_DT AS last_immune_date,
				'DM COVID-19 Vaccine HMT Status' AS VAC_Status,
				'DM COVID-19 Vaccine HMT Discontinue Reason' AS COVID_discontine_Reason,
				'DM COVID-19 Vaccine HMT Discontinue Comment' AS COVID_discontine_comment,
				'DM COVID-19 Vaccine HMT Postpone Reason' AS COVID_postpone_reason,
				'DM COVID-19 Vaccine HMT Postpone Comment' AS COVID_Postpone_Comment
			FROM (
				SELECT
					b.networked_id,
					r.rule_name,
					a.METRIC_STRING_VALUE
				FROM {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_REG_DATA_METRICS') }} a
				JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_REGISTRY_DATA_INFO') }} b
					ON b.record_id = a.record_id
				JOIN {{ source('helix_analytics_de_proj_raw','RAW_CL_CHRG_EDIT_RULE') }} r
					ON r.rule_id = a.metrics_id
				WHERE metrics_id IN (
					3347042, 97442, 3339066, 97443, 3346884, 3346893, 3346889, 3347072, 3347074, 3347075,
					3347078, 3347408, 3349755, 3346258, 3346259, 3346260, 3346263, 3346264, 3346890,
					3346169, 3346888, 3347071, 3365977, 3347073, 3347077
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
			LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_DATE_DIMENSION') }} dat
				ON dat.EPIC_DTE = TRY_CAST('DM Most Recent Flu Shot Date In Last Year (Local and External Data)' AS NUMBER)
			LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_DATE_DIMENSION') }} dat1
				ON dat1.EPIC_DTE = TRY_CAST('DM Influenza Vaccine HMT Postpone Until Date' AS NUMBER)
			LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_DATE_DIMENSION') }} dat2
				ON dat2.EPIC_DTE = TRY_CAST('DM Last COVID-19 Imm Date (Local and External Data)' AS NUMBER)
			LEFT JOIN (
				SELECT
					reg.pat_id,
					z_reg.REGADDL_PAT_5_C,
					z_reg.NAME,
					z_reg.NHSN_Report_Category
				FROM {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_REGADDL_PAT') }} reg
				JOIN (
					SELECT
						REGADDL_PAT_5_C,
						NAME,
						CASE
							WHEN REGADDL_PAT_5_C IN (3, 4, 9, 11, 17, 24, 27, 28, 31, 36, 37, 39, 53) THEN 'Physicians including Fellows, Other licensed independent practitioners (NP/PA), advanced practice nurses'
							WHEN REGADDL_PAT_5_C IN (20, 43, 47, 50, 54) THEN 'Adult students, trainees, volunteers, residents, interns'
							ELSE 'All contract workers'
						END AS NHSN_Report_Category
					FROM {{ source('helix_analytics_de_proj_raw','RAW_ZC_REGADDL_PAT_5')}} --??
				) z_reg
					ON z_reg.REGADDL_PAT_5_C = reg.REGADDL_PAT_5_C
			) REGADDL
				ON REGADDL.pat_id = networked_id
			WHERE
				SUBSTR('DM EZID ID Number', 3, 6) IS NULL
				AND 'DM MHS HCW Vaccine Program Role' IS NOT NULL
        )
    ORDER BY
        MMC_EZID
),
emp_data AS (
    SELECT
        CASE
            WHEN PERSONNEL_AREA = 'MMC-Wakefield' AND ORG_UNIT_NUMERATOR IN (20000661, 20000666, 20100052, 20101142)
            THEN 'Wakefield Rehab'
            WHEN cost_center_number IN ('0000020032', '0000020050', '0000020047')
            THEN 'FORDHAM HOMECARE'
            WHEN PERSONNEL_AREA IN ('Bronx Community Health Network',
                                    'Bronx RHIO',
                                    'CMO The Care Mgmt Company',
                                    'Gunhill MRI PC',
                                    'Monte Hosp Housing Section II',
                                    'Montefiore Health Systems',
                                    'Montefiore IT',
                                    'Montefiore Residential Corp I',
                                    'Mosholu Preservations Corp',
                                    'North Ambulatory Care Ctr',
                                    'Univ Behavioral Associates')
            THEN 'MMC-Moses'
            WHEN DISTRIBUTION_POINT IN ('180005', '180010', '180011', '180014', '180015', '180025', '180035', '180040',
                                        '180045', '180055', '180070', '180115', '180120', '180125', '180130', '180135')
            THEN 'MMC-Moses'
            WHEN ORG_UNIT_NUMERATOR IN ('20001055') THEN 'DIALYSIS WAKEFIELD'
            WHEN ORG_UNIT_NUMERATOR IN ('20101001') THEN 'PEDIATRIC DIALYSIS'
            ELSE PERSONNEL_AREA
        END AS Flu_campus,
        CASE
            WHEN ORG_UNIT_NUMERATOR IN ('20000739') THEN 'INPATIENT PSYCH WAKEFIELD'
            WHEN ORG_UNIT_NUMERATOR IN ('20000416') THEN 'INPATIENT PSYCH MOSES'
            WHEN ORG_UNIT_NUMERATOR IN ('20001055') THEN 'DIALYSIS WAKEFIELD'
            WHEN ORG_UNIT_NUMERATOR IN ('20101001') THEN 'PEDIATRIC DIALYSIS'
            WHEN PERSONNEL_AREA = 'MMC-Wakefield' AND ORG_UNIT_NUMERATOR IN (20000661, 20000666, 20100052, 20101142) THEN 'Wakefield Rehab'
            WHEN cost_center_number IN ('0000020032', '0000020050', '0000020047') THEN 'FORDHAM HOMECARE'
            WHEN PERSONNEL_AREA IN ('Bronx Community Health Network',
                                    'Bronx RHIO',
                                    'CMO The Care Mgmt Company',
                                    'Gunhill MRI PC',
                                    'Monte Hosp Housing Section II',
                                    'Montefiore Health Systems',
                                    'Montefiore IT',
                                    'Montefiore Residential Corp I',
                                    'Mosholu Preservations Corp',
                                    'North Ambulatory Care Ctr',
                                    'Univ Behavioral Associates') THEN 'MMC-Moses'
            WHEN DISTRIBUTION_POINT IN
                 ('180005', '180010', '180011', '180014', '180015', '180025', '180035', '180040',
                  '180045', '180055', '180070', '180115', '180120', '180125', '180130', '180135') THEN 'WEST.SQUARE'
            ELSE PERSONNEL_AREA
        END AS COVID_campus,
        SUBSTR(a.EMPLOYEE_ID_SK, 3, 6) AS edw_ezid,
        a.employee_name AS edw_emloyee_name,
        a.employee_status AS edw_employee_status,
        a.cost_center_number AS edw_cost_center_number,
        a.cost_center_description AS edw_cost_center_description,
        a.job_title AS edw_job_title,
        a.employee_group AS edw_employee_group,
        a.employee_subgroup AS edw_employee_subgroup,
        a.personnel_area AS edw_personnel_area,
        a.personnel_subarea AS edw_personnel_subarea,
        a.ORG_UNIT_NUMERATOR AS edw_org_unit_number,
        a.organizational_unit AS edw_organizational_unit,
        a.job_cluster AS edw_job_cluster,
        a.loa_status AS edw_loa_status,
        CASE WHEN a.patient_facing_flag_yn = 'Y' THEN 'Pt. Facing' ELSE 'Not Pt. Facing' END AS patient_facing,
        (SELECT ACTUAL_DATE FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE WHERE ACTUAL_DATE = TERMINATION_DATE) AS termination_date,
        (SELECT ACTUAL_DATE FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE WHERE ACTUAL_DATE = GREATEST(REHIRE_DATE, HIRE_DATE)) AS edw_hire_date,
        a.fte_percent AS edw_fte_percent
    FROM
        {{ source('helix_analytics_de_proj_cdw','DIM_EMPLOYEE')}} a
    WHERE
        (employee_status = 'Active' OR
        TERMINATION_DATE > (
            CASE
                WHEN TO_CHAR(CURRENT_DATE, 'MM') IN ('04', '05', '06', '07') THEN
                    (SELECT MAX(actual_date) FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE
                     WHERE TO_CHAR(actual_date, 'DD-MON') = '31-MAR' AND actual_date < CURRENT_DATE)
                ELSE
                    (SELECT MIN(actual_date) FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE
                     WHERE TO_CHAR(actual_date, 'DD-MON') = '31-MAR' AND actual_date > CURRENT_DATE)
            END
        ))
        AND GREATEST(REHIRE_DATE, HIRE_DATE) < (
            CASE
                WHEN TO_CHAR(CURRENT_DATE, 'MM') IN ('04', '05', '06', '07') THEN
                    (SELECT MAX(actual_date) FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE
                     WHERE TO_CHAR(actual_date, 'DD-MON') = '30-JUN' AND actual_date < CURRENT_DATE)
                ELSE
                    (SELECT MIN(actual_date) FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE
                     WHERE TO_CHAR(actual_date, 'DD-MON') = '30-JUN' AND actual_date > CURRENT_DATE)
            END
        )
        AND PERSONNEL_AREA NOT IN ('LWE MNR New Rochelle', 'LWE SECC Schaffer', 'LWE MMV Mount Vernon')
),
flu_season_dates AS (
    SELECT
        (SELECT MAX(actual_date) FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE WHERE TO_CHAR(actual_date, 'DD-MON') = '01-AUG' AND actual_date < CURRENT_DATE()) AS season_start_date,
        (SELECT MAX(date_key) FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE WHERE TO_CHAR(actual_date, 'DD-MON') = '01-AUG' AND actual_date < CURRENT_DATE()) AS season_start_date_key,
        CASE WHEN TO_CHAR(ADD_MONTHS(CURRENT_DATE(), 0), 'MM') IN ('07')
             THEN (SELECT MAX(actual_date) FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE WHERE TO_CHAR(actual_date, 'DD-MON') = '30-JUN' AND actual_date < ADD_MONTHS(CURRENT_DATE(), 0))
             ELSE (SELECT MIN(actual_date) FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE WHERE TO_CHAR(actual_date, 'DD-MON') = '30-JUN' AND actual_date > ADD_MONTHS(CURRENT_DATE(), 0))
        END AS season_end_date,
        CASE WHEN TO_CHAR(ADD_MONTHS(CURRENT_DATE(), 0), 'MM') IN ('07')
             THEN (SELECT MAX(date_key) FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE WHERE TO_CHAR(actual_date, 'DD-MON') = '30-JUN' AND actual_date < ADD_MONTHS(CURRENT_DATE(), 0))
             ELSE (SELECT MIN(date_key) FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE WHERE TO_CHAR(actual_date, 'DD-MON') = '30-JUN' AND actual_date > ADD_MONTHS(CURRENT_DATE(), 0))
        END AS season_end_date_key
),
vac AS (
    SELECT
        CASE
            WHEN last_Flu_date BETWEEN d.season_start_date AND d.season_end_date AND administer_local = 1
            THEN 'Received the Flu Shot Locally'
            WHEN last_Flu_date BETWEEN d.season_start_date AND d.season_end_date AND NVL(administer_local, 0) != 1
            THEN 'Received the Flu Shot Elsewhere'
            WHEN Flu_Status = 'Discontinued' AND discontine_Reason = 'Patient Refuses'
            THEN 'Declined the Flu Shot'
            WHEN Flu_Status = 'Postponed' AND Postpone_Reason = 'Patient Declines Flu Vaccine This Season'
            THEN 'Declined the Flu Shot'
            WHEN Flu_Status = 'Postponed' THEN 'Other Postponed'
            WHEN Flu_Status = 'Discontinued' AND discontine_Reason IN ('History of Guillian-Barre',
                                                                        'Severe allergic reaction to vaccine or ingredient',
                                                                        'Not a Candidate')
            THEN 'Medical Contraindication'
            WHEN Flu_Status = 'Discontinued' THEN 'Other Discontined'
            WHEN (Flu_Status = 'Overdue' OR Flu_Status IS NULL)
            THEN 'Unknown Status'
            WHEN (Flu_Status = 'Not Due' AND registry.mmc_ezid IS NOT NULL)
            THEN 'Unknown Status'
            ELSE 'Unspecified'
        END AS flu_category,
        CASE
            WHEN last_immune_date >= TO_DATE('08/26/2024', 'MM/DD/YYYY') THEN 'Covid Current Vaccine'
            WHEN (vac_status = 'Discontinued' AND COVID_discontine_Reason = 'Patient Refuses')
              OR (vac_Status = 'Postponed' AND covid_Postpone_Reason = 'Patient Declines Flu Vaccine This Season') THEN 'Decline Covid Vaccine'
            WHEN vac_status = 'Postponed' THEN 'Other Postponed'
            WHEN vac_Status = 'Discontinued' AND COVID_discontine_Reason IN ('History of Guillian-Barre', 'Severe allergic reaction to vaccine or ingredient', 'Not a Candidate') THEN 'Medical Contraindication'
            WHEN vac_Status = 'Discontinued' THEN 'Other Discontinued'
            WHEN (vac_Status = 'Overdue' OR vac_Status = 'Not Due' OR vac_Status IS NULL OR vac_Status = 'Completed') THEN 'Unknown Status' ELSE 'Unspecified'
        END AS covid_category,
        p.pat_id,
        p.pat_mrn_id,
        p.Last_name,
        p.First_name,
        p.DOB,
        p.Y65_yn,
        p.senior_yn,
        ps.name AS Pat_status,
        Registry.Occupation,
        Registry.MMC_EZID,
        et.name AS Emp_status,
        Registry.HCW_Role,
        NHSN_Report_Category,
        Registry.employer,
        Registry.Flu_Status,
        Registry.last_Flu_date AS last_Flu_date,
        Registry.discontine_Reason,
        Registry.discontine_comment,
        Registry.Postpone_Reason,
        Registry.Postpone_Comment,
        Registry.Postpone_Until_Date,
        Registry.administer_local,
        d.season_start_date,
        d.season_end_date,
        CASE WHEN Registry.mmc_ezid IS NULL THEN 'Pt. Facing' ELSE emp.PATIENT_FACING END AS PATIENT_FACING,
        emp.edw_fte_percent,
        emp.EDW_HIRE_DATE,
        emp.TERMINATION_DATE,
        emp.EDW_JOB_CLUSTER,
        emp.EDW_EMPLOYEE_SUBGROUP,
        emp.EDW_EMPLOYEE_GROUP,
        emp.EDW_JOB_TITLE,
        emp.EDW_COST_CENTER_DESCRIPTION,
        emp.EDW_COST_CENTER_NUMBER,
        emp.EDW_ORGANIZATIONAL_UNIT,
        emp.EDW_ORG_UNIT_NUMBER,
        emp.EDW_PERSONNEL_SUBAREA,
        emp.EDW_PERSONNEL_AREA,
        emp.EDW_LOA_STATUS,
        emp.EDW_EMPLOYEE_STATUS,
        emp.EDW_EMLOYEE_NAME,
        emp.COVID_campus,
        emp.flu_campus,
        CASE WHEN registry.nhsn_report_category IS NOT NULL THEN 1 ELSE 0 END AS HCP_Eligible,
        CASE WHEN registry.nhsn_report_category != 'All contract workers' THEN 1 ELSE 0 END AS all_core_hcp,
        CASE WHEN registry.nhsn_report_category IS NOT NULL THEN 1 ELSE 0 END AS all_hcp,
        CASE WHEN registry.nhsn_report_category = 'MMC Employee' THEN 1 ELSE 0 END AS employee_hcp,
        CASE WHEN registry.nhsn_report_category = 'Physicians including Fellows, Other licensed independent practitioners (NP/PA), advanced practice nurses' THEN 1 ELSE 0 END AS non_employee_licensed,
        CASE WHEN registry.nhsn_report_category = 'Adult students, trainees, volunteers, residents, interns' THEN 1 ELSE 0 END AS non_employee_student,
        CASE WHEN registry.nhsn_report_category = 'All contract workers' THEN 1 ELSE 0 END AS non_employee_other,
        CASE WHEN (emp.flu_campus IN ('Montefiore Westchester Comm Co', 'Conversion'))
                  OR (emp.patient_facing = 'Not Pt. Facing' AND emp.flu_campus != 'FORDHAM HOMECARE')
                  OR ((Flu_Status = 'Overdue' OR Flu_Status IS NULL) AND emp.edw_loa_status = 'On LOA')
                  OR ((Flu_Status = 'Overdue' OR Flu_Status IS NULL) AND emp.edw_employee_group = 'Per Diem')
                  OR ((Flu_Status = 'Not Due' AND registry.mmc_ezid IS NOT NULL) AND emp.edw_loa_status = 'On LOA')
                  OR ((Flu_Status = 'Not Due' AND registry.mmc_ezid IS NOT NULL) AND emp.edw_employee_group = 'Per Diem')
            THEN 'Y'
            ELSE 'N'
        END AS flu_exclude_ind,
        Registry.Pfizer_counts,
        Registry.Moderna_counts,
        Registry.Janssen_counts,
        Registry.AstraZeneca_counts,
        Registry.Unspecified_counts,
        Registry.new_Covid_Vac_counts,
        Registry.last_immune_date,
        Registry.VAC_Status,
        Registry.COVID_discontine_Reason,
        Registry.COVID_discontine_comment,
        Registry.COVID_postpone_reason,
        Registry.COVID_Postpone_Comment
    FROM
        Registry
    JOIN
        (
            SELECT
                pat_id,
                pat_mrn_id,
                pat_last_name AS Last_name,
                pat_first_name AS First_name,
                birth_date AS DOB,
                empy_status_c,
                pat_status_c,
                CASE WHEN ADD_MONTHS(birth_date, 12 * 50) > CURRENT_DATE() THEN 'N' ELSE 'Y' END AS senior_yn,
                CASE WHEN ADD_MONTHS(birth_date, 12 * 65) > CURRENT_DATE() THEN 'N' ELSE 'Y' END AS Y65_yn
            FROM
                {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_PATIENT') }}
        ) p
        ON p.pat_id = Registry.networked_id
    JOIN
        {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_PATIENT') }} p3
        ON p3.pat_id = p.pat_id
    JOIN
        flu_season_dates d
        ON 1 = 1
    LEFT JOIN
        {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_ZC_EMPY_STAT') }} et
        ON et.EMPY_STAT_C = p.EMPY_STATUS_C
    LEFT JOIN
        {{ source('helix_analytics_de_proj_raw','RAW_ZC_PATIENT_STATUS') }} ps
        ON ps.PATIENT_STATUS_C = p.PAT_STATUS_C
    LEFT JOIN
        emp_data emp
        ON emp.edw_ezid = Registry.MMC_EZID
    WHERE
        (p.PAT_STATUS_C = 1 OR p.PAT_STATUS_C IS NULL)
        AND (registry.mmc_ezid IS NULL OR emp.edw_ezid IS NOT NULL)
),
detail AS (
    SELECT
        CASE WHEN a.flu_category IN ('Other Postponed', 'Other Discontined') THEN 'Declined the Flu Shot'
             ELSE a.flu_category
        END AS flu_nhsn_category,
        a.flu_category,
        CASE WHEN a.flu_campus IS NULL THEN 'MMC-Moses' ELSE a.flu_campus END AS flu_report_campus,
        a.pat_mrn_id,
        a.EDW_EMLOYEE_NAME AS employee_name,
        a.mmc_ezid,
        a.hcw_role,
        a.nhsn_report_category,
        a.employer,
        a.flu_status,
        a.last_flu_date,
        a.discontine_reason,
        a.discontine_comment,
        a.postpone_reason,
        a.postpone_comment,
        a.postpone_until_date,
        a.administer_local,
        a.season_start_date,
        a.season_end_date,
        a.EDW_EMPLOYEE_STATUS,
        a.EDW_LOA_STATUS,
        a.EDW_PERSONNEL_AREA,
        a.EDW_PERSONNEL_SUBAREA,
        a.EDW_ORG_UNIT_NUMBER,
        a.EDW_ORGANIZATIONAL_UNIT,
        a.EDW_COST_CENTER_NUMBER,
        a.EDW_COST_CENTER_DESCRIPTION,
        a.EDW_JOB_TITLE,
        a.EDW_EMPLOYEE_GROUP,
        a.EDW_EMPLOYEE_SUBGROUP,
        a.EDW_JOB_CLUSTER,
        a.TERMINATION_DATE,
        a.EDW_HIRE_DATE,
        a.EDW_FTE_PERCENT,
        a.PATIENT_FACING,
        a.HCP_ELIGIBLE,
        a.ALL_CORE_HCP,
        a.ALL_HCP,
        a.EMPLOYEE_HCP,
        a.NON_EMPLOYEE_LICENSED,
        a.NON_EMPLOYEE_STUDENT,
        a.NON_EMPLOYEE_OTHER,
        CASE WHEN a.flu_category = 'Received the Flu Shot Locally' THEN 1 ELSE 0 END AS received_local,
        CASE WHEN a.flu_category = 'Received the Flu Shot Elsewhere' THEN 1 ELSE 0 END AS received_external,
        CASE WHEN a.flu_category = 'Medical Contraindication' THEN 1 ELSE 0 END AS medical_condition,
        CASE WHEN a.flu_category IN ('Declined the Flu Shot', 'Other Postponed', 'Other Discontined') THEN 1 ELSE 0 END AS declined,
        CASE WHEN a.flu_category = 'Unknown Status' THEN 1 ELSE 0 END AS unknown_status,
        CASE WHEN a.flu_category = 'Unspecified' OR (a.mmc_ezid IS NULL AND a.flu_category = 'Unknown Status') THEN 'Y' ELSE a.flu_exclude_ind
        END AS flu_exclude_ind,
        CASE WHEN a.MMC_EZID IS NOT NULL AND a.Emp_status NOT IN ('Retired', 'Not Employed', 'Former Employee') THEN 'MMC Employee'
             ELSE a.NHSN_Report_Category
        END AS covid_NHSN_Report_Category,
        CASE WHEN a.covid_campus IS NULL THEN 'MMC-Moses' ELSE a.covid_campus END AS covid_campus,
        a.covid_category,
        CASE WHEN
            (a.covid_category = 'No Info' AND a.Emp_status = 'On Leave' AND a.MMC_EZID IS NOT NULL)
            OR (a.HCW_Role IS NULL AND a.Emp_status IN ('Not Employed', 'Former Employee', 'Retired') AND a.MMC_EZID IS NOT NULL)
            OR (a.EDW_PERSONNEL_AREA IN ('Montefiore Westchester Comm Co', 'Conversion'))
            OR (a.TERMINATION_DATE < (SELECT MIN(actual_date) FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE
                                      WHERE actual_date BETWEEN DATEADD(DAY, -14, CURRENT_DATE()) AND CURRENT_DATE() AND TRIM(DAYOFWEEK(actual_date)) = 'Monday'))
            OR (a.EDW_HIRE_DATE > (SELECT MAX(actual_date) FROM DA_HELIX_DB_TEST.CDW_CLINICAL.DIM_DATE
                                   WHERE actual_date BETWEEN DATEADD(DAY, -14, CURRENT_DATE()) AND CURRENT_DATE() AND TRIM(DAYOFWEEK(actual_date)) = 'Monday'))
            OR (a.patient_facing = 'Not Pt. Facing' AND a.covid_campus != 'FORDHAM HOMECARE')
            OR (a.edw_loa_status = 'On LOA')
            OR (a.edw_employee_group = 'Per Diem')
            OR (a.mmc_ezid IS NULL)
        THEN 'Y' ELSE 'N' END AS covid_EXLD_IND,
        a.senior_yn,
        a.Y65_yn,
        CASE WHEN a.covid_category IN ('Medical Contraindication') THEN 1 ELSE 0 END AS covid_medical_condition,
        CASE WHEN a.covid_category IN ('Decline Covid Vaccine', 'Other Postponed', 'Other Discontinued') THEN 1 ELSE 0 END AS covid_declined,
        CASE WHEN a.covid_category IN ('Unknown Status', 'Unspecified') THEN 1 ELSE 0 END AS covid_unknown_status,
        CASE WHEN a.covid_category IN ('Covid Current Vaccine') THEN 1 ELSE 0 END AS covid_up_to_date,
		--CASE WHEN a.covid_category = 'Covid Current Vaccine' THEN a.last_immune_date ELSE NULL END AS covid_up_to_date,
        a.Pfizer_counts,
        a.Moderna_counts,
        a.Janssen_counts,
        a.AstraZeneca_counts,
        a.Unspecified_counts,
        a.new_Covid_Vac_counts,
        a.last_immune_date,
        a.VAC_Status,
        a.COVID_discontine_Reason,
        a.COVID_discontine_comment,
        a.COVID_postpone_reason,
        a.COVID_Postpone_Comment
    FROM
        vac a
)
SELECT
    b.flu_nhsn_category,
    b.flu_category,
    b.flu_report_campus,
    b.pat_mrn_id AS PATIENT_MRN_ID,
    b.employee_name,
    b.mmc_ezid,
    b.hcw_role,
    b.nhsn_report_category,
    b.employer,
    b.flu_status,
    b.last_flu_date,
    b.discontine_reason AS DISCONTINUE_REASON,
    b.discontine_comment AS DISCONTINUE_COMMENT,
    b.postpone_reason,
    b.postpone_comment,
    b.postpone_until_date,
    b.administer_local,
    b.season_start_date,
    b.season_end_date,
    b.EDW_EMPLOYEE_STATUS,
    b.EDW_LOA_STATUS,
    b.EDW_PERSONNEL_AREA,
    b.EDW_PERSONNEL_SUBAREA,
    b.EDW_ORG_UNIT_NUMBER,
    b.EDW_ORGANIZATIONAL_UNIT,
    b.EDW_COST_CENTER_NUMBER,
    b.EDW_COST_CENTER_DESCRIPTION,
    b.EDW_JOB_TITLE,
    b.EDW_EMPLOYEE_GROUP,
    b.EDW_EMPLOYEE_SUBGROUP,
    b.EDW_JOB_CLUSTER,
    b.TERMINATION_DATE,
    b.EDW_HIRE_DATE,
    b.EDW_FTE_PERCENT,
    b.PATIENT_FACING,
    b.HCP_ELIGIBLE,
    b.ALL_CORE_HCP,
    b.ALL_HCP,
    b.EMPLOYEE_HCP,
    b.NON_EMPLOYEE_LICENSED,
    b.NON_EMPLOYEE_STUDENT,
    b.NON_EMPLOYEE_OTHER,
    b.received_local,
    b.received_external,
    b.medical_condition,
    b.declined,
    b.unknown_status,
    b.flu_exclude_ind AS FLU_EXCLUDE_INDICATOR,
    b.covid_NHSN_Report_Category,
    b.covid_campus,
    b.covid_category,
    b.covid_EXLD_IND AS COVID_EXCLUDED_INDICATOR,
    b.senior_yn,
    b.Y65_yn,
    b.covid_medical_condition,
    b.covid_declined,
    b.covid_unknown_status,
    b.covid_up_to_date,
    b.Pfizer_counts,
    b.Moderna_counts,
    b.Janssen_counts,
    b.AstraZeneca_counts,
    b.Unspecified_counts,
    b.new_Covid_Vac_counts,
    b.last_immune_date,
    b.VAC_Status,
    b.COVID_discontine_Reason AS COVID_DISCONTINUE_REASON,
    b.COVID_discontine_comment AS COVID_DISCONTINUE_COMMENT,
    b.COVID_postpone_reason,
    b.COVID_Postpone_Comment,
    CASE WHEN b.covid_nhsn_report_category IS NOT NULL THEN 1 ELSE 0 END AS covid_HCP_Eligible,
    CASE WHEN b.covid_nhsn_report_category != 'All contract workers' THEN 1 ELSE 0 END AS covid_all_core_hcp,
    CASE WHEN b.covid_nhsn_report_category IS NOT NULL THEN 1 ELSE 0 END AS covid_all_hcp,
    CASE WHEN b.covid_nhsn_report_category = 'MMC Employee' THEN 1 ELSE 0 END AS covid_employee_hcp,
    CASE WHEN b.covid_nhsn_report_category = 'Physicians including Fellows, Other licensed independent practitioners (NP/PA), advanced practice nurses' THEN 1 ELSE 0 END AS covid_non_employee_licensed,
    CASE WHEN b.covid_nhsn_report_category = 'Adult students, trainees, volunteers, residents, interns' THEN 1 ELSE 0 END AS covid_non_employee_student,
    CASE WHEN b.covid_nhsn_report_category = 'All contract workers' THEN 1 ELSE 0 END AS covid_non_employee_other,
	'EPIC' AS DATA_SOURCE_NAME,
	{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    detail b
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
