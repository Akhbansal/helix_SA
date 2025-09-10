
--Model to load incremental data from STG_NHSN_HAI_CAUTI

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_NHSN_HAI_CAUTI',
    unique_key='DEFINITION',
    pre_hook=["{{ get_materialization() }}",
    "{{ set_query_tagging() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_NHSN_HAI_CAUTI'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}"],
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
    RAW_CLARITY_NHSN_HAI_CAUTI.summaryYQ AS SUMMARY_YEAR_MONTH,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CAUTI.infCount) AS INFECTION_COUNT,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CAUTI.numPred) AS PREDICTED_INFECTIONS,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CAUTI.numcldays) AS CATHETER_DAYS,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CAUTI.SIR_pval) AS SIR_P_VALUE,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CAUTI.SIR) AS SIR,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CAUTI.sir95ci) AS SIR_95PCT_CONFIDENCE_INTERVAL,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CAUTI.SIR_pctl) AS SIR_PERCENTILE,
    RAW_CLARITY_NHSN_HAI_CAUTI.locationType AS LOCATION_TYPE,
    RAW_CLARITY_NHSN_HAI_CAUTI.locCDC AS CDC_LOCATION,
    RAW_CLARITY_NHSN_HAI_CAUTI.orgID AS NHSN_ORGANIZATION_ID,
    RAW_CLARITY_NHSN_HAI_CAUTI.facType AS FACILITY_TYPE,
    RAW_CLARITY_NHSN_HAI_CAUTI.medType AS AFFILIATION_TYPE,
    RAW_CLARITY_NHSN_HAI_CAUTI.state AS STATE,
    RAW_CLARITY_NHSN_HAI_CAUTI.ccn AS CCN,
    RAW_CLARITY_NHSN_HAI_CAUTI.location AS LOCATION,
    RAW_CLARITY_NHSN_HAI_CAUTI.months AS MONTHS,
    SUBSTR(RAW_CLARITY_NHSN_HAI_CAUTI.summaryYQ,1,4) AS v_YEAR,
    CAST(SUBSTR(CAST(summaryYQ AS STRING), 6, 2) AS INTEGER) AS v_MONTH,
    1 AS v_DATE,
    TO_DATE(CONCAT(v_YEAR, '-', v_MONTH, '-', v_DATE)) AS CAUTI_DATE, 
    CASE 
        WHEN RAW_CLARITY_NHSN_HAI_CAUTI.orgid = '10019' THEN 'Moses'
        WHEN RAW_CLARITY_NHSN_HAI_CAUTI.orgid = '11407' THEN 'Einstein'
        WHEN RAW_CLARITY_NHSN_HAI_CAUTI.orgid = '10911' THEN 'Wakefield'
        WHEN RAW_CLARITY_NHSN_HAI_CAUTI.orgid = '10975' THEN 'MMV'
        WHEN RAW_CLARITY_NHSN_HAI_CAUTI.orgid = '11013' THEN 'MNR'
        WHEN RAW_CLARITY_NHSN_HAI_CAUTI.orgid = '10980' THEN 'Nyack'
        WHEN RAW_CLARITY_NHSN_HAI_CAUTI.orgid = '10773' THEN 'SLCH'
        WHEN RAW_CLARITY_NHSN_HAI_CAUTI.orgid = '10791' THEN 'WPH'
        WHEN RAW_CLARITY_NHSN_HAI_CAUTI.orgid = '10991' THEN 'SJMC'
        WHEN RAW_CLARITY_NHSN_HAI_CAUTI.orgid = '10936' THEN 'SJRH-Yonkers'
        WHEN RAW_CLARITY_NHSN_HAI_CAUTI.orgid = '41272' THEN 'SJRH-Dobbs Ferry'
        ELSE NULL
    END AS FACILITY,
    (
        SELECT 
            CASE WHEN MAX(DEFINITION) IS NULL THEN 1 ELSE MAX(DEFINITION) + 1 END
        FROM {{this}}
    ) AS DEFINITION,

    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_NHSN_HAI_CAUTI.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_NHSN_HAI_CAUTI") }} RAW_CLARITY_NHSN_HAI_CAUTI

    

{% if is_incremental() %}
    WHERE RAW_CLARITY_NHSN_HAI_CAUTI.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_NHSN_HAI_CAUTI.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        