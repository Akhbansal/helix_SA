--Model to load incremental data from FACT_BUDGET_INPATIENT_DAILY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_BUDGET_INPATIENT_DAILY',
    unique_key=['BUDGET_DATE','FACILITY_ID','SERVICE_GROUP_ID'], 
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_IPADC_BUDGET'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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

SELECT
STG_BUDGET_INPATIENT_DAILY.FACILITYID	AS 	FACILITY_ID	,
COALESCE(
            (SELECT MAX(BUDGET_INPATIENT_DAILY_ID)
            FROM {{ this }}), 0
    ) + ROW_NUMBER() OVER (ORDER BY FACILITY_ID) AS BUDGET_INPATIENT_DAILY_ID,
TO_DATE(STG_BUDGET_INPATIENT_DAILY.BUDGETDATE, 'MM/DD/YYYY HH24:MI')	AS 	BUDGET_DATE	,
STG_BUDGET_INPATIENT_DAILY.SERVICEGROUPID	AS 	SERVICE_GROUP_ID	,
STG_BUDGET_INPATIENT_DAILY.ADMIT_BUDGET	AS 	ADMIT_BUDGET	,
STG_BUDGET_INPATIENT_DAILY.DISCHARGEBUDGET	AS 	DISCHARGE_BUDGET	,
STG_BUDGET_INPATIENT_DAILY.LOSBUDGET	AS 	LENGTH_OF_STAY_BUDGET	,
STG_BUDGET_INPATIENT_DAILY.CMI_TARGET	AS 	CMI_TARGET	,
STG_BUDGET_INPATIENT_DAILY.CENSUS_BUDGET	AS 	CENSUS_BUDGET	,
NULL	AS 	YTD_ADC	,
avg(STG_BUDGET_INPATIENT_DAILY.dischargebudget) over (partition by facilityid, servicegroupid, EXTRACT (YEAR FROM BUDGET_DATE ))	AS 	LENGTH_OF_STAY_WEIGHTED	,
sum(STG_BUDGET_INPATIENT_DAILY.dischargebudget) over (partition by facilityid, servicegroupid, EXTRACT (YEAR FROM BUDGET_DATE )) 	AS 	LENGTH_OF_STAY_DENOMINATOR	,
avg(STG_BUDGET_INPATIENT_DAILY.dischargebudget) over (partition by facilityid, servicegroupid, EXTRACT (YEAR FROM BUDGET_DATE )) * STG_BUDGET_INPATIENT_DAILY.LOSBUDGET 	AS 	CMI_WEIGHTED	,
sum(STG_BUDGET_INPATIENT_DAILY.dischargebudget) over (partition by facilityid, servicegroupid, EXTRACT (YEAR FROM BUDGET_DATE )) * STG_BUDGET_INPATIENT_DAILY.CMI_TARGET 	AS 	CMI_DENOMINATOR	,
NULL	AS 	MTD_ADC	,
'EPIC' AS DATA_SOURCE_NAME,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref('helix_stg_monthly_premier_stg_ipadc_budget') }} STG_BUDGET_INPATIENT_DAILY

{% if is_incremental() %}
   WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
