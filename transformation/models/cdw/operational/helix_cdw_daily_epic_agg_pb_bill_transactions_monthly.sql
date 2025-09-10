--Model to load incremental data from AGG_PB_BILL_TRANSACTIONS_MONTHLY
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='AGG_PB_BILL_TRANSACTIONS_MONTHLY',
    unique_key=['NATIVE_BILLING_PROVIDER_ID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw', 'AGG_PB_BILL_TRANSACTIONS_MONTHLY'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}",
    "TRUNCATE TABLE {{ this }}"],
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

WITH CTE as (
SELECT
	pd.PERIOD AS POST_DATE_PERIOD,
	a.BILLING_PROVIDER_KEY AS BILLING_PROVIDER_KEY ,
	a.NATIVE_BILLING_PROVIDER_ID as NATIVE_BILLING_PROVIDER_ID,
	fca.DEPARTMENT_SPECIALTY as DEPARTMENT_SPECIALTY,
	fca.PROVIDER_SUBSPECIALTY as DEPARTMENT_SPECIALTY,
	fca.PROVIDER_TYPE as PROVIDER_TYPE,
	fca.CFTE_TOTAL as CFTE_TOTAL,
	sum(a.RVU_WORK) as RVU_WORK,
	bg.GROUPER_CODE as BILL_AREA_GROUPER_CODE,
	bg.GROUPER_NAME as BILL_AREA_GROUPER_NAME,
	bg.GRP_DESC as  BILL_AREA_GRP_DESC,
	a.BILL_AREA_KEY as BILL_AREA_KEY,
	a.DEPARTMENT_KEY as DEPARTMENT_KEY,
	fca.PROVIDER_KEY as PROVIDER_KEY,
	fca.START_DATE_KEY as PROVIDER_KEY,
	fca.TERM_DATE_KEY as TERM_DATE_KEY,
	fca.LEAVE_DATE_KEY as LEAVE_DATE_KEY,
	fca.LEAVE_RETURN_KEY as LEAVE_RETURN_KEY,
	fca.YEAR_MONTH as YEAR_MONTH
FROM {{ source('helix_analytics_de_proj_cdw','FACT_BILLING_TRANSACTION') }} a
LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DATE') }} pd on a.POST_DATE_KEY = pd.DATEKEY
LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_DATE') }} sd on a.SERVICE_DATE_KEY = sd.DATEKEY
LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_BILL_AREA_GROUPER') }} bg ON bg.BILL_AREA_KEY = a.BILL_AREA_KEY AND bg.GROUPER_CODE = '17'
LEFT JOIN {{ source('helix_analytics_de_proj_cdw','FACT_CARTS_ALLOCATION') }} fca ON fca.YEAR_MONTH = pd.PERIOD
	AND fca.NATIVE_EPIC_PROVIDER_ID = a.NATIVE_BILLING_PROVIDER_ID
	AND bg.GRP_DESC = fca.DEPARTMENT_SPECIALTY
WHERE a.POST_DATE >= add_months(trunc(sysdate,'MM'),-24)
AND a.DETAIL_TYPE IN (1,10)
AND a.BILLING_SYSTEM_TYPE = 'PROFESSIONAL'
GROUP BY
	pd.PERIOD,
	a.BILLING_PROVIDER_KEY,
	a.NATIVE_BILLING_PROVIDER_ID,
	bg.GRP_DESC,
	fca.DEPARTMENT_SPECIALTY,
	fca.PROVIDER_SUBSPECIALTY,
	fca.PROVIDER_TYPE,
	fca.CFTE_TOTAL,
	bg.GROUPER_CODE,
	bg.GROUPER_NAME,
	bg.GRP_DESC,
	a.BILL_AREA_KEY,
	a.DEPARTMENT_KEY,
	fca.PROVIDER_KEY,
	fca.START_DATE_KEY,
	fca.TERM_DATE_KEY,
	fca.LEAVE_DATE_KEY,
	fca.LEAVE_RETURN_KEY,
	fca.YEAR_MONTH)
		
SELECT 
CTE.POST_DATE_PERIOD AS POST_DATE_PERIOD,
CTE.BILLING_PROVIDER_KEY AS BILLING_PROVIDER_KEY ,
CTE.NATIVE_BILLING_PROVIDER_ID as NATIVE_BILLING_PROVIDER_ID,
CTE.DEPARTMENT_SPECIALTY as DEPARTMENT_SPECIALTY,
CTE.PROVIDER_SUBSPECIALTY as DEPARTMENT_SPECIALTY,
CTE.PROVIDER_TYPE as PROVIDER_TYPE,
CTE.CFTE_TOTAL as CFTE_TOTAL,
CTE.RVU_WORK AS RVU_WORK,
CTE.BILL_AREA_GROUPER_CODE AS BILL_AREA_GROUPER_CODE,
CTE.BILL_AREA_GROUPER_NAME AS BILL_AREA_GROUPER_NAME,
CTE.BILL_AREA_GRP_DESC AS BILL_AREA_GRP_DESC,
CTE.BILL_AREA_KEY as BILL_AREA_KEY,
CTE.DEPARTMENT_KEY as DEPARTMENT_KEY,
CTE.PROVIDER_KEY as PROVIDER_KEY,
CTE.START_DATE_KEY as PROVIDER_KEY,
CTE.TERM_DATE_KEY as TERM_DATE_KEY,
CTE.LEAVE_DATE_KEY as LEAVE_DATE_KEY,
CTE.LEAVE_RETURN_KEY as LEAVE_RETURN_KEY,
CTE.YEAR_MONTH as YEAR_MONTH,
'EPIC' AS DATA_SOURCE_NAME,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM CTE

{% if is_incremental() %}
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}