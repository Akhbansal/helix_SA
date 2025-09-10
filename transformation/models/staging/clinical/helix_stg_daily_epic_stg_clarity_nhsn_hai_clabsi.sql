
--Model to load incremental data from STG_NHSN_HAI_CLABSI

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_NHSN_HAI_CLABSI',
    unique_key='DEFINITION',
    pre_hook=["{{ get_materialization() }}",
    "{{ set_query_tagging() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_NHSN_HAI_CLABSI'),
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
    RAW_CLARITY_NHSN_HAI_CLABSI.summaryYQ AS SUMMARY_YEAR_MONTH,
    CAST(infCount AS NUMBER) AS INFECTION_COUNT,
    CAST(numPred AS NUMBER) AS PREDICTED_INFECTIONS,
    CAST(numcldays AS NUMBER) AS CENTRAL_LINE_DAYS,
    CAST(SIR_pval AS NUMBER) AS SIR_P_VALUE,
    CAST(SIR AS NUMBER) AS SIR,
    CAST(sir95ci AS NUMBER) AS SIR_95PCT_CONFIDENCE_INTERVAL,
    CAST(SIR_pctl AS NUMBER) AS SIR_PERCENTILE,
    RAW_CLARITY_NHSN_HAI_CLABSI.locationType AS LOCATION_TYPE,
    RAW_CLARITY_NHSN_HAI_CLABSI.locCDC AS CDC_LOCATION,
    RAW_CLARITY_NHSN_HAI_CLABSI.orgid AS NHSN_ORGANIZATION_ID,
    RAW_CLARITY_NHSN_HAI_CLABSI.facType AS FACILITY_TYPE,
    RAW_CLARITY_NHSN_HAI_CLABSI.medType AS AFFILIATION_TYPE,
    RAW_CLARITY_NHSN_HAI_CLABSI.state AS STATE,
    RAW_CLARITY_NHSN_HAI_CLABSI.ccn AS CCN,
    RAW_CLARITY_NHSN_HAI_CLABSI.location AS LOCATION,
    CAST(months AS INTEGER) AS MONTHS,
    SUBSTR(CAST(summaryYQ AS STRING), 1, 4) AS v_YEAR,
    CAST(SUBSTR(CAST(summaryYQ AS STRING), 6, 2) AS INTEGER) AS v_MONTH,
    1 AS v_DATE,
    TO_DATE(CONCAT(v_YEAR, '-', v_MONTH, '-', v_DATE)) AS CLABSI_DATE,
    CASE orgid
        WHEN '10019' THEN 'Moses'
        WHEN '11407' THEN 'Einstein'
        WHEN '10911' THEN 'Wakefield'
        WHEN '10975' THEN 'MMV'
        WHEN '11013' THEN 'MNR'
        WHEN '10980' THEN 'Nyack'
        WHEN '10773' THEN 'SLCH'
        WHEN '10791' THEN 'WPH'
        WHEN '10991' THEN 'SJMC'
        WHEN '10936' THEN 'SJRH-Yonkers'
        WHEN '41272' THEN 'SJRH-Dobbs Ferry'
        ELSE NULL
    END AS FACILITY,
    'clabsi' AS DEFINITION,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_NHSN_HAI_CLABSI.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_NHSN_HAI_CLABSI") }} RAW_CLARITY_NHSN_HAI_CLABSI
    




{% if is_incremental() %}
    WHERE RAW_CLARITY_NHSN_HAI_CLABSI.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_NHSN_HAI_CLABSI.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        