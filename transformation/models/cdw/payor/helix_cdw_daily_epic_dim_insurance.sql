
--Model to load incremental data from DIM_INSURANCE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_INSURANCE',
    unique_key='PAYOR_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_EPP'),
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


        
SELECT 
    DIM_PAYOR.PAYOR_ID_SK AS PAYOR_ID,
    DIM_PLAN_TYPE.PLAN_TYPE_ID_SK AS INS_PLAN_TYPE_ID,
    DIM_PRODUCT_TYPE.PRODUCT_TYPE_ID_SK AS INS_PRODUCT_TYPE_ID,
    LTRIM(RTRIM(STG_CLARITY_EPP.BENEFIT_PLAN_NAME)) AS INSURANCE_DESCRIPTION,
    LTRIM(RTRIM(STG_CLARITY_EPP.RPT_GRP_ONE)) AS INSURANCE_CODE,
    NULL AS INSURANCE_PLAN_ID,
    DIM_COVERAGE_TYPE.COVERAGE_TYPE_ID_SK AS INS_COVERAGE_TYPE_ID,
    STG_CLARITY_ZC_RECORD_STAT_EPP.NAME AS INSURANCE_STATUS,
    NULL AS PAY_GROUP_1,
    NULL AS PAY_GROUP_2,
    NULL AS CMI_TYPE,
    NULL AS GROUPER,
    NULL AS INSURANCE_GROUP_ABBREVIATION,
    COALESCE(
            (SELECT MAX(INSURANCE_ID) 
            FROM {{ this }}), 0
        ) + ROW_NUMBER() OVER (ORDER BY DIM_PAYOR.PAYOR_ID_SK) AS INSURANCE_ID,

    NULL AS OUT_SWT,
    NULL AS INSURANCE_GROUP,
    NULL AS PAY_MAT,
    NULL AS SUGG_STATE,
    NULL AS SUGG_ZIPCODE,
    NULL AS IPA_TYPE,
    DIM_IPA.Ipa_ID as IPA_ID,
    TO_CHAR(STG_CLARITY_EPP.BENEFIT_PLAN_ID) AS NATIVE_INSURANCE_ID,
    NULL AS NATIVE_INSURANCE_LINE_OF_BUSINESS_LONG_ID,
    NULL AS NATIVE_INSURANCE_LINE_OF_BUSINESS_ID,
    DECODE( STG_CLARITY_FC.FINANCIAL_CLASS_NAME ,'CMO' ,1 , 0) AS NATIVE_IPA_ID,
    NULL AS NATIVE_PAYGROUP_ID,
    NULL AS NATIVE_INSURANCE_RPT_CATEGORY_1_ID,
    NULL AS NATIVE_INSURANCE_RPT_CATEGORY_2_WCNF_ID,
    NULL AS NATIVE_INSURANCE_RPT_CATEGORY_3_CA_ID,
    NULL AS NATIVE_INSURANCE_RPT_CATEGORY_4_ID,
    NULL AS NATIVE_INSURANCE_RPT_CATEGORY_5_ID,
    NULL AS NATIVE_INSURANCE_RPT_CATEGORY_6_ID,
    TO_CHAR(STG_CLARITY_EPP.PLAN_TYPE_C) AS NATIVE_INSURANCE_PLAN_TYPE_ID,
    TO_CHAR(STG_CLARITY_EPP.CVG_TYPE_C) AS NATIVE_INSURANCE_COVERAGE_TYPE_ID,
    DIM_PRODUCT_TYPE.NATIVE_INSURANCE_PRODUCT_TYPE_ID AS NATIVE_INSURANCE_PRODUCT_TYPE_ID,--NativeInsProductTypeId
    TO_CHAR(STG_CLARITY_EPP.PAYOR_ID) AS NATIVE_PAYOR_ID,
    NULL AS INSURANCE_REPORT_CATEGORY_1,
    NULL AS INSURANCE_REPORT_CATEGORY_2,
    NULL AS INSURANCE_REPORT_CATEGORY_3,
    NULL AS INSURANCE_REPORT_CATEGORY_4,
    NULL AS INSURANCE_REPORT_CATEGORY_5,
    NULL AS INSURANCE_REPORT_CATEGORY_6,
    NULL AS PLAN_ORDER,
    NULL AS PLAN_NAME,
    NULL AS MAPPED_PLAN_CODE,
    NULL AS PLAN_CODE,
    NULL AS PLAN_YEAR,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_EPP.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_epp") }} STG_CLARITY_EPP

    LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PAYOR") }} DIM_PAYOR 
	ON DIM_PAYOR.PAYOR_ID_SK = STG_CLARITY_EPP.PAYOR_ID AND DIM_PAYOR.DATA_SOURCE_NAME = 'EPIC'--NATIVE_PAYOR_ID

	LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PLAN_TYPE") }} DIM_PLAN_TYPE 
	ON DIM_PLAN_TYPE.NATIVE_INSURANCE_PLAN_TYPE_ID= TO_CHAR(STG_CLARITY_EPP.PLAN_TYPE_C) AND DIM_PAYOR.DATA_SOURCE_NAME = 'EPIC'

	LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_COVERAGE_TYPE") }}  DIM_COVERAGE_TYPE 
	ON DIM_COVERAGE_TYPE.NATIVE_COVERAGE_TYPE_ID = TO_CHAR(STG_CLARITY_EPP.CVG_TYPE_C)

	LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_zc_record_stat_epp') }} STG_CLARITY_ZC_RECORD_STAT_EPP 
	ON STG_CLARITY_ZC_RECORD_STAT_EPP.RECORD_STAT_EPP_C=STG_CLARITY_EPP.RECORD_STAT_EPP_C

    LEFT JOIN  {{ ref('helix_stg_daily_epic_stg_clarity_epm') }} STG_CLARITY_EPM 
    ON STG_CLARITY_EPM.PAYOR_ID=STG_CLARITY_EPP.PAYOR_ID

	LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_fc') }} STG_CLARITY_FC 
	ON STG_CLARITY_FC.FINANCIAL_CLASS=STG_CLARITY_EPM.FINANCIAL_CLASS 

    LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_epp_2') }} STG_CLARITY_EPP_2  
    ON STG_CLARITY_EPP.BENEFIT_PLAN_ID = STG_CLARITY_EPP_2.BENEFIT_PLAN_ID

    LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_zc_prod_type') }} STG_ZC_PROD_TYPE
    ON STG_CLARITY_EPP_2.PROD_TYPE_C = STG_ZC_PROD_TYPE.PROD_TYPE_C
	
    LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_PRODUCT_TYPE") }} DIM_PRODUCT_TYPE 
	ON UPPER(DIM_PRODUCT_TYPE.PRODUCT_TYPE_DESCRIPTION) = UPPER(LTRIM(RTRIM(STG_CLARITY_EPP.PRODUCT_TYPE))) --AND SOURCESYSTEM = 'EPIC' --INSPRODUCTTYPEDESC

    LEFT JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_IPA") }}  DIM_IPA
    ON DIM_IPA.NATIVE_IPA_ID = CASE WHEN STG_CLARITY_FC.FINANCIAL_CLASS_NAME = 'CMO' THEN 1 ELSE 0 END



{% if is_incremental() %}
    where STG_CLARITY_EPP.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_INSURANCE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        