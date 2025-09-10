
--Model to load incremental data from STG_NHSN_HAI_ALLCDIFF_PAT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT',
    unique_key='EVENT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{ set_query_tagging() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT'),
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
    RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT.eventID AS EVENT_ID,
    RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT.orgID AS NHSN_ORGANIZATION_ID,
    RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT.location AS LOCATION,
    RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT.patID AS PATIENT_ID,
    RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT.spcOrgType AS SPECIFIC_ORGANISM,
    RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT.outpatient AS IS_PERFORMED_IN_OUTPAT_SET_YN,
    RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT.prevPos AS PREVIOUS_ORGANISM_INFECTION,
    RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT.onset AS ONSET,
    RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT.cdiAssay AS CDI_ASSAY,

    TO_DATE(TO_VARCHAR(admitDate), 'MM/DD/YYYY') AS FACILITY_ADMISSION_DATE,
    TO_DATE(TO_VARCHAR(locationAdmitDate), 'MM/DD/YYYY') AS LOCATION_ADMISSION_DATE,
    RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT.specimenSource AS SPECIMEN_SOURCE_DESCRIPTION,
    TO_DATE(TO_VARCHAR(specimenDate), 'MM/DD/YYYY') AS SPECIMENT_COLLECTION_DATE,

    TO_DECIMAL(FWCDIF_facIncHOCount) AS CDIF_FAC_INCDT_HO_LAB_EVNT_CNT,
    TO_DECIMAL(FWCDIF_admPrevCOCount) AS CDIF_CO_ADMIS_PREVAL_LAB_CNT,

    CASE 
        WHEN orgID='10019' THEN 'Moses'
        WHEN orgID='11407' THEN 'Einstein'
        WHEN orgID='10911' THEN 'Wakefield'
        WHEN orgID='10975' THEN 'MMV'
        WHEN orgID='11013' THEN 'MNR'
        WHEN orgID='10980' THEN 'Nyack'
        WHEN orgID='10773' THEN 'SLCH'
        WHEN orgID='10791' THEN 'WPH'
        WHEN orgID='10991' THEN 'SJMC'
        WHEN orgID='10936' THEN 'SJRH-Yonkers'
        WHEN orgID='41272' THEN 'SJRH-Dobbs Ferry'
        ELSE NULL
    END AS FACILITY,

    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT") }} RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT

    

{% if is_incremental() %}
    WHERE RAW_CLARITY_NHSN_HAI_ALLCDIFF_PAT.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        







