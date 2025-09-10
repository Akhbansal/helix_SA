
--Model to load incremental data from STG_CLARITY_DEPARTMENTDIM

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_DEPARTMENTDIM',
    unique_key='DepartmentEpicId',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_caboodle', 'RAW_DEPARTMENTDIM'),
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
    RAW_DEPARTMENTDIM.DepartmentKey AS DepartmentKey,
    RAW_DEPARTMENTDIM.BedEpicId AS BedEpicId,
    RAW_DEPARTMENTDIM.BedName AS BedName,
    RAW_DEPARTMENTDIM.BedInCensus AS BedInCensus,
    RAW_DEPARTMENTDIM.RoomEpicId AS RoomEpicId,
    RAW_DEPARTMENTDIM.RoomName AS RoomName,
    RAW_DEPARTMENTDIM.RoomGroupName AS RoomGroupName,
    RAW_DEPARTMENTDIM.DepartmentEpicId AS DepartmentEpicId,
    RAW_DEPARTMENTDIM.DepartmentName AS DepartmentName,
    RAW_DEPARTMENTDIM.DepartmentExternalName AS DepartmentExternalName,
    RAW_DEPARTMENTDIM.DepartmentAbbreviation AS DepartmentAbbreviation,
    RAW_DEPARTMENTDIM.DepartmentCenter AS DepartmentCenter,
    RAW_DEPARTMENTDIM.DepartmentSpecialty AS DepartmentSpecialty,
    RAW_DEPARTMENTDIM.RestrictedDepartment AS RestrictedDepartment,
    RAW_DEPARTMENTDIM.OtherAreaName AS OtherAreaName,
    RAW_DEPARTMENTDIM.LocationEpicId AS LocationEpicId,
    RAW_DEPARTMENTDIM.LocationName AS LocationName,
    RAW_DEPARTMENTDIM.LocationAbbreviation AS LocationAbbreviation,
    RAW_DEPARTMENTDIM.LocationCcn AS LocationCcn,
    RAW_DEPARTMENTDIM.ServiceAreaEpicId AS ServiceAreaEpicId,
    RAW_DEPARTMENTDIM.ServiceAreaName AS ServiceAreaName,
    RAW_DEPARTMENTDIM.CareAreaName AS CareAreaName,
    RAW_DEPARTMENTDIM.SubmitterEpicId AS SubmitterEpicId,
    RAW_DEPARTMENTDIM.EmrParticipantLevel AS EmrParticipantLevel,
    RAW_DEPARTMENTDIM.Type AS Type,
    RAW_DEPARTMENTDIM.Address AS Address,
    RAW_DEPARTMENTDIM.City AS City,
    RAW_DEPARTMENTDIM.County AS County,
    RAW_DEPARTMENTDIM.StateOrProvince AS StateOrProvince,
    RAW_DEPARTMENTDIM.Country AS Country,
    RAW_DEPARTMENTDIM.PostalCode AS PostalCode,
    RAW_DEPARTMENTDIM.StateOrProvinceAbbreviation AS StateOrProvinceAbbreviation,
    RAW_DEPARTMENTDIM.IsBed AS IsBed,
    RAW_DEPARTMENTDIM.IsRoom AS IsRoom,
    RAW_DEPARTMENTDIM.IsRoomGroup AS IsRoomGroup,
    RAW_DEPARTMENTDIM.CareAreaEpicId AS CareAreaEpicId,
    RAW_DEPARTMENTDIM.IsCareArea AS IsCareArea,
    RAW_DEPARTMENTDIM.IsSubmitter AS IsSubmitter,
    RAW_DEPARTMENTDIM.IsDepartment AS IsDepartment,
    RAW_DEPARTMENTDIM.IsLocation AS IsLocation,
    RAW_DEPARTMENTDIM.IsServiceArea AS IsServiceArea,
    RAW_DEPARTMENTDIM.ParentLocationEpicId AS ParentLocationEpicId,
    RAW_DEPARTMENTDIM.ParentLocationName AS ParentLocationName,
    RAW_DEPARTMENTDIM.RegionEpicId AS RegionEpicId,
    RAW_DEPARTMENTDIM.RegionName AS RegionName,
    RAW_DEPARTMENTDIM._CreationInstant AS _CreationInstant,
    RAW_DEPARTMENTDIM._LastUpdatedInstant AS _LastUpdatedInstant,
    RAW_DEPARTMENTDIM._IsInferred AS _IsInferred,
    RAW_DEPARTMENTDIM._IsDeleted AS _IsDeleted,
    RAW_DEPARTMENTDIM._PrimaryPackageToImpactRecord AS _PrimaryPackageToImpactRecord,
    RAW_DEPARTMENTDIM._MostRecentPackageToImpactRecord AS _MostRecentPackageToImpactRecord,
    RAW_DEPARTMENTDIM._NumberOfSources AS _NumberOfSources,
    RAW_DEPARTMENTDIM._HasSourceClarity AS _HasSourceClarity,
    RAW_DEPARTMENTDIM._DeletedFromSourceClarity AS _DeletedFromSourceClarity,
    RAW_DEPARTMENTDIM.Name AS Name,
    RAW_DEPARTMENTDIM.DepartmentType AS DepartmentType,
    RAW_DEPARTMENTDIM.DepartmentServiceGrouper AS DepartmentServiceGrouper,
    RAW_DEPARTMENTDIM.DepartmentLevelOfCareGrouper AS DepartmentLevelOfCareGrouper,
    RAW_DEPARTMENTDIM.IsFacilityProfile AS IsFacilityProfile,
    RAW_DEPARTMENTDIM.IsBusinessSegment AS IsBusinessSegment,
    RAW_DEPARTMENTDIM.IsServiceAreaOrBusinessSegment AS IsServiceAreaOrBusinessSegment,
    RAW_DEPARTMENTDIM.HomeCareCCN AS HomeCareCCN,
    RAW_DEPARTMENTDIM._IsDeletedByMerge AS _IsDeletedByMerge,
    RAW_DEPARTMENTDIM.RoomGroupEpicId AS RoomGroupEpicId,
    RAW_DEPARTMENTDIM.DepartmentSpecialtyEpicId AS DepartmentSpecialtyEpicId,
    RAW_DEPARTMENTDIM.DepartmentSpecialtyAbbreviation AS DepartmentSpecialtyAbbreviation,
    RAW_DEPARTMENTDIM.LocationCcnEpicId AS LocationCcnEpicId,
    RAW_DEPARTMENTDIM.LicenseType AS LicenseType,
    RAW_DEPARTMENTDIM.IsBehavioralHealth AS IsBehavioralHealth,
    RAW_DEPARTMENTDIM.DepartmentStandardSpecialty AS DepartmentStandardSpecialty,
    RAW_DEPARTMENTDIM.CcnInpatientKey AS CcnInpatientKey,
    RAW_DEPARTMENTDIM.OperatingRoomEpicId AS OperatingRoomEpicId,
    RAW_DEPARTMENTDIM.EndOfDayAppointmentProcessingOffset AS EndOfDayAppointmentProcessingOffset,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_DEPARTMENTDIM._LASTUPDATEDINSTANT AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_caboodle", "RAW_DEPARTMENTDIM") }} RAW_DEPARTMENTDIM
    

{% if is_incremental() %}
    WHERE COALESCE(RAW_DEPARTMENTDIM._LASTUPDATEDINSTANT,'2000-01-01') > (select COALESCE(max(STG_CLARITY_DEPARTMENTDIM.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        