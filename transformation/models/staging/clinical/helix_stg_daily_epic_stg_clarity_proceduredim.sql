
--Model to load incremental data from STG_CLARITY_PROCEDUREDIM

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PROCEDUREDIM',
    unique_key='Procedure_Key',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_caboodle', 'RAW_PROCEDUREDIM'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name'),
        '_LASTUPDATEDINSTANT'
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
    RAW_PROCEDUREDIM.ProcedureKey AS Procedure_Key,
    RAW_PROCEDUREDIM.DurableKey AS Durable_Key,
    RAW_PROCEDUREDIM.ProcedureEpicId AS Procedure_Epic_Id,
    RAW_PROCEDUREDIM.Name AS Name,
    RAW_PROCEDUREDIM.ShortName AS Short_Name,
    RAW_PROCEDUREDIM.PatientFriendlyName AS Patient_Friendly_Name,
    RAW_PROCEDUREDIM.Category AS Category,
    RAW_PROCEDUREDIM.Code AS Code,
    RAW_PROCEDUREDIM.RevenueCode AS Revenue_Code,
    RAW_PROCEDUREDIM.CptCode AS Cpt_Code,
    RAW_PROCEDUREDIM.HcpcsCode AS Hcpcs_Code,
    RAW_PROCEDUREDIM.AdaCode AS Ada_Code,
    RAW_PROCEDUREDIM.AsaCode AS Asa_Code,
    RAW_PROCEDUREDIM.OtherCodeType AS Other_Code_Type,
    RAW_PROCEDUREDIM.OtherCode AS Other_Code,
    RAW_PROCEDUREDIM.Level AS Level,
    RAW_PROCEDUREDIM.StartDate AS Start_Date,
    RAW_PROCEDUREDIM.EndDate AS End_Date,
    RAW_PROCEDUREDIM.IsCurrent AS Is_Current,
    RAW_PROCEDUREDIM.CodeSet AS Code_Set,
    RAW_PROCEDUREDIM.ClinicalClassificationSoftwareGroupName AS Clinical_Classification_Software_Group_Name,
    RAW_PROCEDUREDIM.PrimaryValueSetName AS Primary_Value_Set_Name,
    RAW_PROCEDUREDIM.PrimaryValueSetDetailName AS Primary_Value_Set_Detail_Name,
    RAW_PROCEDUREDIM.PrimaryValueSetOutpatientPriority AS Primary_Value_Set_Outpatient_Priority,
    RAW_PROCEDUREDIM.IsProcedurePrioritizedOutpatientValueSet AS Is_Procedure_Prioritized_Outpatient_Value_Set,
    RAW_PROCEDUREDIM.ClinicalClassificationLevelOne AS Clinical_Classification_Level_One,
    RAW_PROCEDUREDIM.ClinicalClassificationLevelTwo AS Clinical_Classification_Level_Two,
    RAW_PROCEDUREDIM.ClinicalClassificationLevelThree AS Clinical_Classification_Level_Three,
    RAW_PROCEDUREDIM.BreastImagingProcedureType AS Breast_Imaging_Procedure_Type,
    RAW_PROCEDUREDIM.BreastImagingBiopsyGuidance AS Breast_Imaging_Biopsy_Guidance,
    RAW_PROCEDUREDIM.SurgicalProcedureEpicId AS Surgical_Procedure_Epic_Id,
    RAW_PROCEDUREDIM._CreationInstant AS Creation_Instant,
    RAW_PROCEDUREDIM._LastUpdatedInstant AS Last_Updated_Instant,
    RAW_PROCEDUREDIM._IsInferred AS Is_Inferred,
    RAW_PROCEDUREDIM._IsDeleted AS Is_Deleted,
    RAW_PROCEDUREDIM._PrimaryPackageToImpactRecord AS Primary_Package_To_Impact_Record,
    RAW_PROCEDUREDIM._MostRecentPackageToImpactRecord AS Most_Recent_Package_To_Impact_Record,
    RAW_PROCEDUREDIM._NumberOfSources AS Number_Of_Sources,
    RAW_PROCEDUREDIM._HasSourceClarity AS Has_Source_Clarity,
    RAW_PROCEDUREDIM._DeletedFromSourceClarity AS Deleted_From_Source_Clarity,
    RAW_PROCEDUREDIM._HasSourcePublishedValueSet AS Has_Source_Published_Value_Set,
    RAW_PROCEDUREDIM._DeletedFromSourcePublishedValueSet AS Deleted_From_Source_Published_Value_Set,
    RAW_PROCEDUREDIM.ClinicalClassificationSoftwareGroupEpicId AS Clinical_Classification_Software_Group_Epic_Id,
    RAW_PROCEDUREDIM.ProcedureAnatomicalRegionComboKey AS Procedure_Anatomical_Region_Combo_Key,
    RAW_PROCEDUREDIM.ProcedureAnatomicalRegionComboIdTypeId AS Procedure_Anatomical_Region_Combo_Id_Type_Id,
    RAW_PROCEDUREDIM.ProcedureAnatomicalRegionNumericId AS Procedure_Anatomical_Region_Numeric_Id,
    RAW_PROCEDUREDIM.ProcedureAnatomicalRegionComboId AS Procedure_Anatomical_Region_Combo_Id,
    RAW_PROCEDUREDIM.IsTomosynthesis AS Is_Tomosynthesis,
    RAW_PROCEDUREDIM.ScreeningProgramProcedureType AS Screening_Program_Procedure_Type,
    RAW_PROCEDUREDIM.IsLungScreeningProgramProcedure AS Is_Lung_Screening_Program_Procedure,
    RAW_PROCEDUREDIM._IsDeletedByMerge AS Is_Deleted_By_Merge,
    RAW_PROCEDUREDIM.ResultReportType AS Result_Report_Type,
    RAW_PROCEDUREDIM.StandardizedModalityType AS Standardized_Modality_Type,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_PROCEDUREDIM._LASTUPDATEDINSTANT AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_caboodle", "RAW_PROCEDUREDIM") }} RAW_PROCEDUREDIM
    

{% if is_incremental() %}
    WHERE RAW_PROCEDUREDIM._LASTUPDATEDINSTANT > (select COALESCE(max(STG_CLARITY_PROCEDUREDIM.LAST_MODIFIED_DATE), '1900-01-01') from {{this}} )
     AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        