
--Model to load incremental data from FACT_NHSN_HAI_CDIFF_PAT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_NHSN_HAI_CDIFF_PAT',
    unique_key='EVENT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{ set_query_tagging() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT'),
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
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.EVENT_ID AS EVENT_ID,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.NHSN_ORGANIZATION_ID AS NHSN_ORGANIZATION_ID,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.LOCATION AS LOCATION,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.PATIENT_ID AS PATIENT_ID,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.SPECIFIC_ORGANISM AS SPECIFIC_ORGANISM,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.IS_PERFORMED_IN_OUTPAT_SET_YN AS PERFORMED_IN_OUTPATIENT_SETTING,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.PREVIOUS_ORGANISM_INFECTION AS PREVIOUS_ORGANISM_INFECTION,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.ONSET AS ONSET,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.CDI_ASSAY AS CDI_ASSAY,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.FACILITY_ADMISSION_DATE AS FACILITY_ADMISSION_DATE,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.LOCATION_ADMISSION_DATE AS LOCATION_ADMISSION_DATE,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.SPECIMEN_SOURCE_DESCRIPTION AS SPECIMEN_SOURCE_DESCRIPTION,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.SPECIMENT_COLLECTION_DATE AS SPECIMEN_COLLECTION_DATE,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.CDIF_FAC_INCDT_HO_LAB_EVNT_CNT AS CDIF_FACILITY_INCIDENT_HOSPITAL_LAB_EVENT_COUNT,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.CDIF_CO_ADMIS_PREVAL_LAB_CNT AS CDIF_COMMUNITY_ONSET_ADMISSION_PREVALENCE_LAB_COUNT,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.FACILITY AS FACILITY,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_nhsn_hai_allcdiff_pat") }} STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT
    

{% if is_incremental() %}
    WHERE STG_CLARITY_NHSN_HAI_ALLCDIFF_PAT.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_NHSN_HAI_CDIFF_PAT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        