
--Model to load incremental data from DIM_PAYOR

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_PAYOR',
    unique_key='NATIVE_PAYOR_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_EPM'),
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
    
    COALESCE(
            (SELECT MAX(PAYOR_ID_SK) 
            FROM {{ source('helix_analytics_de_proj_cdw','DIM_PAYOR')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY STG_CLARITY_EPM.PAYOR_ID ) AS PAYOR_ID_SK,
    STG_CLARITY_EPM.PAYOR_NAME AS PAYOR_DESCRIPTION,
    cast(STG_CLARITY_EPM.PAYOR_ID as varchar) as NATIVE_PAYOR_ID,
    STG_CLARITY_EPM.ADDR_LINE_1 || STG_CLARITY_EPM.ADDR_LINE_2 AS PAYOR_ADDRESS,
    STG_CLARITY_EPM.CITY AS PAYOR_CITY,
    STG_CLARITY_EPM.STATE_C AS PAYOR_STATE_OR_PROVIDERINCE,
    STG_CLARITY_EPM.SHORT_NAME AS PAYOR_STATE_OR_PROVIDERI_ABBREVIATION,
    STG_CLARITY_EPM.ZIP_CODE AS PAYOR_POSTAL_CODE,
    STG_CLARITY_EPM.DISTRICT_C AS PAYOR_DISTRICT,
    STG_CLARITY_EPM.COUNTY_C AS PAYOR_COUNTY,
    STG_CLARITY_EPM.COUNTRY_C AS PAYOR_COUNTRY,
    STG_CLARITY_EPM.PHONE AS PAYOR_PHONE_NUMBER,
    -- DIM_PAYOR_GROUP.PAYORGROUPDESC AS PAYOR_GROUP_DESCRIPTION,
    NULL AS PAYOR_GROUP_DESCRIPTION,
    STG_CLARITY_EPM.FINANCIAL_CLASS AS FINANCIAL_CLASS,
    -- DIM_PAYOR_GROUP.RISKFLAG AS RISK_FLAG,
    NULL AS RISK_FLAG,
    -- DIM_PAYOR_GROUP.SORTORDER AS SORT_ORDER,
    NULL AS SORT_ORDER,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_EPM.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_epm") }} STG_CLARITY_EPM
    -- there should be a join condition 
    --  {{ source("helix_analytics_de_proj_cdw", "DIM_PAYOR_GROUP") }} DIM_PAYOR_GROUP
    

{% if is_incremental() %}
    WHERE STG_CLARITY_EPM.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_PAYOR.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }} 
{% endif %}

        