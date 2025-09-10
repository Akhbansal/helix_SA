
--Model to load incremental data from STG_CLARITY_LAND_PSTV_PTHLGY_RSLT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_LAND_PSTV_PTHLGY_RSLT',
    unique_key='MRN',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_caboodle', 'RAW_LabComponentDim'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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

WITH CTE AS (
    SELECT
        Patient.PatientEpicId,
        Patient.PrimaryMrn,
        Patient.Sex,
        LabTestFact.FirstFinalVerifiedInstantLT_X AS ResultVerifiedDate,
        NonReportableFact.CaseName,
        NonReportableFact.SpecimenProtocol,
        NonReportableFact.ComponentValue,
        NonReportableFact.ComponentResult,
        NonReportableFact.CollectedInstant,
        CASE 
            WHEN ProviderDim.ProviderEpicID = '*Not Applicable' THEN NULL
            ELSE ProviderDim.ProviderEpicID
        END AS ProviderEpicID,
        CASE 
            WHEN CoverageDim.PayorEpicId = '*Not Applicable' THEN NULL
            ELSE CoverageDim.PayorEpicId
        END AS PayorEpicId,
        LabTestFact.TypeOfCase,
        LabTestFact.OrderedInstantLT_X,
        LabTestFact.laboratory,
        DepartmentDim.departmentname,
        LabTestFact.sourcetype
    FROM
    
        {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabComponentDim') }} AS NonReportableLabComponent
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabNonReportableResultsFactX') }}  AS NonReportableFact
            ON NonReportableLabComponent.LabComponentKey = NonReportableFact.LabComponentKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabNonReportableResultsMappingFactX') }} LabNonReportableResultsMappingFactX
            ON NonReportableFact.LabNonReportableResultsKey = LabNonReportableResultsMappingFactX.LabNonReportableResultsKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabTestFact') }} LabTestFact
            ON LabNonReportableResultsMappingFactX.LabTestKey = LabTestFact.LabTestKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_ProviderDim') }} ProviderDim
            ON LabTestFact.ProviderKey = ProviderDim.ProviderKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_EncounterFact') }} EncounterFact
            ON LabTestFact.EncounterKey = EncounterFact.EncounterKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_COVERAGEDIM') }} CoverageDim
            ON EncounterFact.PrimaryCoverageKey = CoverageDim.CoverageKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabTestComponentResultMappingFact') }} LabTestComponentResultMappingFact
            ON LabTestFact.LabTestKey = LabTestComponentResultMappingFact.LabTestKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabComponentResultFact') }} LabComponentResultFact
            ON LabTestComponentResultMappingFact.LabComponentResultKey = LabComponentResultFact.LabComponentResultKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabComponentDim') }} AS LabComponent
            ON LabComponent.LabComponentKey = LabComponentResultFact.LabComponentKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabComponentResultTextFact') }} LabComponentResultTextFact
            ON LabComponentResultTextFact.LabComponentResultKey = LabComponentResultFact.LabComponentResultKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_PatientDim') }} AS Patient
            ON Patient.PatientKey = NonReportableFact.PatientKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_DATEDIM') }} AS ResultDate
            ON NonReportableFact.ResultVerifiedKey = ResultDate.DateKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_DEPARTMENTDIM') }} DepartmentDim
            ON LabTestFact.OrderDepartmentKey = DepartmentDim.DepartmentKey 
    WHERE
        NonReportableLabComponent.Name IN ('Diagnostic Category')
        AND LabTestFact.FirstFinalVerifiedInstantLT_X > COALESCE('{{ var('fact_patient_cancer_cohort')['backload_date'] }}' , {{ var('fact_patient_cancer_cohort')['mv_StartDate'] }})
        AND LabComponent.Name IN ('Final Diagnosis')
        AND NonReportableFact.ComponentValue IN ('69')
        AND NonReportableFact.ResultStatus IN ('Verified')
        AND LTRIM(RTRIM(NonReportableFact.SpecimenProtocol)) NOT IN ('OLD CASE', 'Add-on Test Case', 'Add-on Test Case (Mol)')

    ----------
    UNION
    ----------

    SELECT
        Patient.PatientEpicId,
        Patient.PrimaryMrn,
        Patient.Sex,
        LabTestFact.FirstFinalVerifiedInstantLT_X AS ResultVerifiedDate,
        NonReportableFact.CaseName,
        NonReportableFact.SpecimenProtocol,
        NonReportableFact.ComponentValue,
        NonReportableFact.ComponentResult,
        NonReportableFact.CollectedInstant,
        CASE 
            WHEN ProviderDim.ProviderEpicID = '*Not Applicable' THEN NULL
            ELSE ProviderDim.ProviderEpicID
        END AS ProviderEpicID,
        CASE 
            WHEN CoverageDim.PayorEpicId = '*Not Applicable' THEN NULL
            ELSE CoverageDim.PayorEpicId
        END AS PayorEpicId,
        LabTestFact.TypeOfCase,
        LabTestFact.OrderedInstantLT_X,
        LabTestFact.laboratory,
        DepartmentDim.departmentname,
        LabTestFact.sourcetype
    FROM
        {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabComponentDim') }} NonReportableLabComponent
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabNonReportableResultsFactX') }} NonReportableFact
            ON NonReportableLabComponent.LabComponentKey = NonReportableFact.LabComponentKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabNonReportableResultsMappingFactX') }} LabNonReportableResultsMappingFactX
            ON NonReportableFact.LabNonReportableResultsKey = LabNonReportableResultsMappingFactX.LabNonReportableResultsKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabTestFact') }} LabTestFact
            ON LabNonReportableResultsMappingFactX.LabTestKey = LabTestFact.LabTestKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_ProviderDim') }} ProviderDim 
            ON LabTestFact.ProviderKey = ProviderDim.ProviderKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_EncounterFact') }} EncounterFact
            ON LabTestFact.EncounterKey = EncounterFact.EncounterKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_COVERAGEDIM') }} CoverageDim
            ON EncounterFact.PrimaryCoverageKey = CoverageDim.CoverageKey 
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabTestComponentResultMappingFact') }} LabTestComponentResultMappingFact
            ON LabTestFact.LabTestKey = LabTestComponentResultMappingFact.LabTestKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabComponentResultFact') }} LabComponentResultFact
            ON LabTestComponentResultMappingFact.LabComponentResultKey = LabComponentResultFact.LabComponentResultKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabComponentDim') }} LabComponent
            ON LabComponent.LabComponentKey = LabComponentResultFact.LabComponentKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_LabComponentResultTextFact') }} LabComponentResultTextFact
            ON LabComponentResultTextFact.LabComponentResultKey = LabComponentResultFact.LabComponentResultKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_PatientDim') }} Patient
            ON Patient.PatientKey = NonReportableFact.PatientKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_DATEDIM') }} ResultDate
            ON NonReportableFact.ResultVerifiedKey = ResultDate.DateKey
        INNER JOIN {{ source('helix_analytics_de_proj_raw_caboodle','RAW_DEPARTMENTDIM') }} DepartmentDim
            ON LabTestFact.OrderDepartmentKey = DepartmentDim.DepartmentKey
    WHERE
        NonReportableLabComponent.Name IN ({{ var('fact_patient_cancer_cohort')['DiagCompName'] }}) -- Use a session variable or replace with a value/list
        AND NonReportableFact.ComponentValue >= '6'
        AND LabTestFact.FirstFinalVerifiedInstantLT_X > COALESCE( {{ var('fact_patient_cancer_cohort')['mv_StartDate'] }},'{{ var('fact_patient_cancer_cohort')['backload_date'] }}')
        AND LabComponent.Name IN ('Interpretation')
        AND NonReportableFact.ResultStatus IN ('Verified')
        AND LTRIM(RTRIM(NonReportableFact.SpecimenProtocol)) NOT IN ('OLD CASE', 'Add-on Test Case', 'Add-on Test Case (Mol)')

    
    Order by 4,7
)
        
SELECT 
    CTE.PatientEpicId AS PATIENT_ID,
    CTE.PrimaryMrn AS MRN,
    CTE.Sex AS PAT_SEX,
    CTE.ResultVerifiedDate AS RSLT_VERIFIED_DATE,
    CTE.CollectedInstant AS COLLECTION_DATE,
    CTE.SpecimenProtocol AS SPECIMEN_PROTOCOL,
    CTE.CaseName AS CASE_NAME,
    CTE.ComponentResult AS CMPNNT_RSLT,
    CTE.ComponentValue AS CMPNNT_VALUE,
    -- CTE.PSTV_PTHLGY_RSLT_RANK AS PSTV_PTHLGY_RSLT_RANK,
    NULL AS PSTV_PTHLGY_RSLT_RANK,
    CTE.ProviderEpicID AS PROVIDER_EPIC_ID,
    CTE.PayorEpicId AS PAYOR_EPIC_ID,
    CTE.TypeOfCase AS CASE_TYPE,
    CTE.OrderedInstantLT_X AS ORDER_DATETIME,
    CTE.ProviderEpicID AS PROVIDERID,
    CTE.PayorEpicId AS PAYORID,
    CTE.laboratory AS PERFORMING_LAB,
    CTE.departmentname AS ORDERING_DEPARTMENT,
    CTE.sourcetype AS SOURCE_TEST_REQUEST,
    'EPIC' AS DATA_SOURCE_NAME,
    CURRENT_TIMESTAMP AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
     CTE
    

{% if is_incremental() %}
    WHERE LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_LAND_PSTV_PTHLGY_RSLT.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        