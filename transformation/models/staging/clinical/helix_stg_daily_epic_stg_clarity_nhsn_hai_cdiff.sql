
--Model to load incremental data from STG_CLARITY_NHSN_HAI_CDIFF

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_NHSN_HAI_CDIFF',
    unique_key='DEFINITION',
    pre_hook=["{{ get_materialization() }}",
    "{{ set_query_tagging() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_NHSN_HAI_CDIFF'),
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
    RAW_CLARITY_NHSN_HAI_CDIFF.summaryYQ AS SUMMARY_YEAR_MONTH,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CDIFF.infCount) AS INFECTION_COUNT,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CDIFF.numPred) AS PREDICTED_INFECTIONS,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CDIFF.numcldays) AS PATIENT_DAYS,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CDIFF.SIR_pval) AS SIR_P_VALUE,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CDIFF.SIR) AS SIR,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CDIFF.sir95ci) AS SIR_95PCT_CONFIDENCE_INTERVAL,
    TO_DECIMAL(RAW_CLARITY_NHSN_HAI_CDIFF.SIR_pctl) AS SIR_PERCENTILE,
    RAW_CLARITY_NHSN_HAI_CDIFF.orgID AS NHSN_ORGANIZATION_ID,
    RAW_CLARITY_NHSN_HAI_CDIFF.facType AS FACILITY_TYPE,
    RAW_CLARITY_NHSN_HAI_CDIFF.medType AS AFFILIATION_TYPE,
    RAW_CLARITY_NHSN_HAI_CDIFF.state AS STATE,
    RAW_CLARITY_NHSN_HAI_CDIFF.ccn AS CCN,
    RAW_CLARITY_NHSN_HAI_CDIFF.location AS LOCATION,
    TO_DATE(TO_CHAR(TO_NUMBER(SUBSTR(RAW_CLARITY_NHSN_HAI_CDIFF.summaryYQ, 1, 4))) || '-' || TO_CHAR(TO_NUMBER(SUBSTR(RAW_CLARITY_NHSN_HAI_CDIFF.summaryYQ, 6, 2))) || '-01') AS CDIFF_DATE,
    CASE 
        WHEN RAW_CLARITY_NHSN_HAI_CDIFF.orgid = '10019' THEN 'Moses'
        WHEN RAW_CLARITY_NHSN_HAI_CDIFF.orgid = '11407' THEN 'Einstein'
        WHEN RAW_CLARITY_NHSN_HAI_CDIFF.orgid = '10911' THEN 'Wakefield'
        WHEN RAW_CLARITY_NHSN_HAI_CDIFF.orgid = '10975' THEN 'MMV'
        WHEN RAW_CLARITY_NHSN_HAI_CDIFF.orgid = '11013' THEN 'MNR'
        WHEN RAW_CLARITY_NHSN_HAI_CDIFF.orgid = '10980' THEN 'Nyack'
        WHEN RAW_CLARITY_NHSN_HAI_CDIFF.orgid = '10773' THEN 'SLCH'
        WHEN RAW_CLARITY_NHSN_HAI_CDIFF.orgid = '10791' THEN 'WPH'
        WHEN RAW_CLARITY_NHSN_HAI_CDIFF.orgid = '10991' THEN 'SJMC'
        WHEN RAW_CLARITY_NHSN_HAI_CDIFF.orgid = '10936' THEN 'SJRH-Yonkers'
        WHEN RAW_CLARITY_NHSN_HAI_CDIFF.orgid = '41272' THEN 'SJRH-Dobbs Ferry'
    END AS FACILITY,
    (SELECT CASE WHEN MAX(DEFINITION)=NULL THEN 1 ELSE MAX(DEFINITION)+1 END AS DEFINITION FROM {{this}}) AS DEFINITION,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_NHSN_HAI_CDIFF.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_NHSN_HAI_CDIFF") }} RAW_CLARITY_NHSN_HAI_CDIFF
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_NHSN_HAI_CDIFF.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_NHSN_HAI_CDIFF.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        