--Model to load incremental data from FACT_TRANSFER_FORM_DATA

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_TRANSFER_FORM_DATA',
    unique_key= 'TRANSFER_FORM_DATA_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_MONTETRANSFERDATA'),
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

    STG_MONTETRANSFERDATA.ID AS TRANSFER_FORM_DATA_ID,
    STG_MONTETRANSFERDATA.TRANSFERCALLDATE AS TRANSFER_CALL_DATE,
    STG_MONTETRANSFERDATA.AdmissionDate AS ADMIT_TED,
    STG_MONTETRANSFERDATA.PatientFirstName AS PATIENT_FIRST_NAME,
    STG_MONTETRANSFERDATA.PATIENTLASTNAME AS PATIENT_LAST_NAME,
    LTRIM(RTRIM(STG_MONTETRANSFERDATA.MRN)) AS MRN,
    FACT_INPATIENT_ENCOUNTER.INPATIENT_ID_SK AS INPATIENT_ID_SK,
    FACT_INPATIENT_ENCOUNTER.NATIVE_ACCOUNT_NUMBER_ID AS NATIVE_ACCOUNT_NUMBER_ID,
    STG_MONTETRANSFERDATA.DateofBirth AS DATE_OF_BIRTH,
    STG_MONTETRANSFERDATA.ReferringHospital AS REFER_HOSPITAL,
    STG_MONTETRANSFERDATA.ReferringMDFirstName AS REFER_PROVIDER_FIRST_NAME,
    STG_MONTETRANSFERDATA.ReferringMDLastName AS REFER_PROVIDER_LAST_NAME,
    STG_MONTETRANSFERDATA.AdmittingCampus AS ADMIT_CAMPUS,
    STG_MONTETRANSFERDATA.AdmittingCampusId AS ADMIT_FACILITY_ID,
    STG_MONTETRANSFERDATA.AdmittingService AS ADMIT_SERVICE,
    STG_MONTETRANSFERDATA.AdmittingServiceId AS ADMIT_SERVICE_ID,
    STG_MONTETRANSFERDATA.AdmittingMDFirstName AS ADMIT_PROVIDER_FIRST_NAME,
    STG_MONTETRANSFERDATA.AdmittingMDLastName AS ADMIT_PROVIDER_LAST_NAME,
    'INFORMATICA' AS DATA_SOURCE_NAME,
    STG_MONTETRANSFERDATA.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
 
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }} 

FROM
    {{ ref('helix_stg_daily_epic_stg_montetransferdata') }} STG_MONTETRANSFERDATA

    LEFT JOIN  {{ ref('helix_cdw_daily_epic_fact_inpatient_encounter') }} FACT_INPATIENT_ENCOUNTER
    ON STG_MONTETRANSFERDATA.MRN = FACT_INPATIENT_ENCOUNTER.MOTHER_MRN 
    AND STG_MONTETRANSFERDATA.AdmittingServiceId = FACT_INPATIENT_ENCOUNTER.ADMITTED_DATE_KEY

{% if is_incremental() %}
    WHERE STG_MONTETRANSFERDATA.LAST_MODIFIED_DATE > (select COALESCE(max(FACT_TRANSFER_FORM_DATA.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}